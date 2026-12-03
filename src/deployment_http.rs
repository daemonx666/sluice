use crate::{
    admin_http::{self, audit, error, response},
    deployment_jobs::{Job, JobError, LEASE_SECONDS, NewJob},
    gateway::Gateway,
};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, env, sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 4096;
const MAX_RESPONSE: usize = 2 * 1024 * 1024;
const NORMAL_TIMEOUT: Duration = Duration::from_secs(20);
const PULL_TIMEOUT: Duration = Duration::from_secs(300);
const BODY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Engine {
    #[default]
    Ollama,
    Vllm,
    Sglang,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeploymentTarget {
    pub base_url: String,
    #[serde(default)]
    engine: Engine,
    #[serde(default)]
    key_env: Option<String>,
    #[serde(default)]
    pub managed_models: BTreeSet<String>,
}
fn valid_model(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'))
        && !value.starts_with('/')
        && !value.ends_with('/')
        && !value
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
}
impl DeploymentTarget {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        let url = self.base_url()?;
        if self.key_env.as_ref().is_some_and(|env| {
            url.scheme() != "https" && !crate::oidc::secure_url(&url)
                || env.is_empty()
                || env.len() > 255
                || !env
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                || !has_secret(env)
        }) {
            return Err("invalid deployment credential configuration".into());
        }
        if self.engine != Engine::Ollama && !self.managed_models.is_empty() {
            return Err("managed_models requires an Ollama deployment".into());
        }
        if self.managed_models.len() > 1024
            || self.managed_models.iter().any(|model| !valid_model(model))
        {
            return Err("invalid managed models".into());
        }
        Ok(())
    }
    pub fn base_url(&self) -> Result<reqwest::Url, String> {
        if self.base_url.len() > 2048
            || self.base_url.trim() != self.base_url
            || self.base_url.chars().any(char::is_control)
        {
            return Err("invalid deployment URL".into());
        }
        let url = reqwest::Url::parse(&self.base_url)
            .map_err(|_| "invalid deployment URL".to_string())?;
        let userinfo = self
            .base_url
            .split_once("://")
            .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
            .is_some_and(|authority| authority.contains('@'));
        if userinfo
            || !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.cannot_be_a_base()
        {
            return Err("invalid deployment URL".into());
        }
        Ok(url)
    }

    fn authenticated(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, ()> {
        if let Some(name) = &self.key_env {
            let key = env::var(name).map_err(|_| ())?;
            if key.is_empty()
                || key.len() > 8192
                || !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
            {
                return Err(());
            }
            return Ok(request.bearer_auth(key));
        }
        Ok(request)
    }
}

fn endpoint(target: &DeploymentTarget, action: &str) -> Option<reqwest::Url> {
    let mut url = target.base_url().ok()?;
    let parts: &[&str] = match (target.engine, action) {
        (Engine::Ollama, "models") => &["api", "tags"],
        (Engine::Ollama, "running") => &["api", "ps"],
        (Engine::Ollama, "pull") => &["api", "pull"],
        (Engine::Ollama, "load" | "unload") => &["api", "generate"],
        (Engine::Vllm | Engine::Sglang, "models") => &["v1", "models"],
        (Engine::Vllm | Engine::Sglang, "health") => &["health"],
        _ => return None,
    };
    url.path_segments_mut().ok()?.pop_if_empty().extend(parts);
    Some(url)
}
fn fail(
    id: &str,
    actor: &str,
    action: &'static str,
    status: StatusCode,
    code: &'static str,
) -> Response {
    audit(actor, action, code, id);
    error(id, status, code)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelBody {
    model: String,
}

pub async fn list(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match admin_http::authenticate(&g, &headers, false, &id, "deployment_list") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let data: Vec<_> = g
        .config
        .deployments
        .iter()
        .map(|(id, target)| {
            let mut row = json!({"id":id,"managed_models":target.managed_models});
            if target.engine != Engine::Ollama {
                row["engine"] = json!(target.engine);
            }
            row
        })
        .collect();
    audit(&actor, "deployment_list", "success", &id);
    response(&id, StatusCode::OK, json!({"data":data}))
}

pub async fn get(
    State(g): State<Arc<Gateway>>,
    Path((target_id, action)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match admin_http::authenticate(&g, &headers, false, &id, "deployment_read") {
        Ok(value) => value,
        Err(response) => return response,
    };
    if !matches!(action.as_str(), "models" | "running" | "health") {
        return fail(
            &id,
            &actor,
            "deployment_read",
            StatusCode::NOT_FOUND,
            "deployment_action_not_found",
        );
    }
    let Some(target) = g.config.deployments.get(&target_id) else {
        return fail(
            &id,
            &actor,
            "deployment_read",
            StatusCode::NOT_FOUND,
            "deployment_not_found",
        );
    };
    let Some(url) = endpoint(target, &action) else {
        return fail(
            &id,
            &actor,
            "deployment_read",
            StatusCode::NOT_IMPLEMENTED,
            "deployment_action_unsupported",
        );
    };
    if !g.permits_upstream(&url) {
        return fail(
            &id,
            &actor,
            "deployment_read",
            StatusCode::BAD_GATEWAY,
            "deployment_egress_denied",
        );
    }
    let deadline = Instant::now() + NORMAL_TIMEOUT;
    let Ok(request) = target.authenticated(g.client.get(url)) else {
        return fail(
            &id,
            &actor,
            "deployment_read",
            StatusCode::SERVICE_UNAVAILABLE,
            "deployment_credential_unavailable",
        );
    };
    let result = timeout_at(deadline, async {
        if action == "health" {
            let upstream = request.send().await.map_err(|_| ())?;
            return upstream
                .status()
                .is_success()
                .then(|| json!({"healthy":true}))
                .ok_or(());
        }
        exchange(request).await
    })
    .await;
    match result {
        Ok(Ok(value)) => {
            audit(&actor, "deployment_read", "success", &id);
            response(&id, StatusCode::OK, json!({"id":target_id,"result":value}))
        }
        _ => fail(
            &id,
            &actor,
            "deployment_read",
            StatusCode::BAD_GATEWAY,
            "deployment_upstream_unavailable",
        ),
    }
}

pub async fn post(
    State(g): State<Arc<Gateway>>,
    Path(target_action): Path<(String, String)>,
    req: Request,
) -> Response {
    submit(g, target_action, req, false).await
}

pub async fn enqueue(
    State(g): State<Arc<Gateway>>,
    Path(target_action): Path<(String, String)>,
    req: Request,
) -> Response {
    submit(g, target_action, req, true).await
}

fn request_key(headers: &HeaderMap) -> Option<String> {
    let all = headers.get_all("idempotency-key");
    let mut values = all.iter();
    let key = values.next()?.to_str().ok()?;
    if values.next().is_some()
        || key.is_empty()
        || key.len() > 128
        || !key
            .bytes()
            .all(|byte| matches!(byte, 0x21..=0x7e) && byte != b',')
    {
        return None;
    }
    Some(key.to_owned())
}

async fn submit(
    g: Arc<Gateway>,
    (target_id, action): (String, String),
    req: Request,
    background: bool,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let audit_action = if background {
        "deployment_enqueue"
    } else {
        "deployment_modify"
    };
    let (actor, _) = match admin_http::authenticate(&g, req.headers(), true, &id, audit_action) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let pending = if background {
        let Some(store) = g.deployment_jobs.as_ref() else {
            return fail(
                &id,
                &actor,
                audit_action,
                StatusCode::NOT_FOUND,
                "deployment_jobs_disabled",
            );
        };
        let Some(key) = request_key(req.headers()) else {
            return fail(
                &id,
                &actor,
                audit_action,
                StatusCode::BAD_REQUEST,
                "invalid_deployment_idempotency_key",
            );
        };
        Some((store, key))
    } else {
        None
    };
    if !matches!(action.as_str(), "pull" | "load" | "unload") {
        return fail(
            &id,
            &actor,
            audit_action,
            StatusCode::NOT_FOUND,
            "deployment_action_not_found",
        );
    }
    let Some(target) = g.config.deployments.get(&target_id) else {
        return fail(
            &id,
            &actor,
            audit_action,
            StatusCode::NOT_FOUND,
            "deployment_not_found",
        );
    };
    if target.engine != Engine::Ollama {
        return fail(
            &id,
            &actor,
            audit_action,
            StatusCode::NOT_IMPLEMENTED,
            "deployment_action_unsupported",
        );
    }
    if req.uri().query().is_some() {
        return fail(
            &id,
            &actor,
            audit_action,
            StatusCode::BAD_REQUEST,
            "invalid_deployment_query",
        );
    }
    let deadline = Instant::now() + action_timeout(&action);
    let bytes = match timeout_at(
        deadline.min(Instant::now() + BODY_TIMEOUT),
        to_bytes(req.into_body(), MAX_BODY),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            return fail(
                &id,
                &actor,
                audit_action,
                StatusCode::BAD_REQUEST,
                "invalid_deployment_body",
            );
        }
        Err(_) => {
            return fail(
                &id,
                &actor,
                audit_action,
                StatusCode::REQUEST_TIMEOUT,
                "deployment_body_timeout",
            );
        }
    };
    let input: ModelBody = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => {
            return fail(
                &id,
                &actor,
                audit_action,
                StatusCode::BAD_REQUEST,
                "invalid_deployment_body",
            );
        }
    };
    if !target.managed_models.contains(&input.model) {
        return fail(
            &id,
            &actor,
            audit_action,
            StatusCode::FORBIDDEN,
            "model_not_managed",
        );
    }
    if !valid_model(&input.model) {
        return fail(
            &id,
            &actor,
            audit_action,
            StatusCode::BAD_REQUEST,
            "invalid_deployment_body",
        );
    }
    let request = match prepare_action(&g, target, &action, &input.model) {
        Ok(request) => request,
        Err((status, code)) => return fail(&id, &actor, audit_action, status, code),
    };
    if let Some((store, idempotency_key)) = pending {
        let Some(target_fingerprint) = job_fingerprint(&g, &actor, target) else {
            return fail(
                &id,
                &actor,
                audit_action,
                StatusCode::SERVICE_UNAVAILABLE,
                "deployment_jobs_unavailable",
            );
        };
        let submission = NewJob {
            actor: actor.clone(),
            target: target_id,
            model: input.model,
            action,
            idempotency_key,
            target_fingerprint,
        };
        return match store.enqueue(submission).await {
            Ok(job) => {
                audit(&actor, audit_action, "accepted", &id);
                job_response(&id, StatusCode::ACCEPTED, job)
            }
            Err(JobError::Conflict) => fail(
                &id,
                &actor,
                audit_action,
                StatusCode::CONFLICT,
                "deployment_job_conflict",
            ),
            Err(_) => fail(
                &id,
                &actor,
                audit_action,
                StatusCode::SERVICE_UNAVAILABLE,
                "deployment_jobs_unavailable",
            ),
        };
    }
    match timeout_at(deadline, exchange(request)).await {
        Ok(Ok(value)) => {
            audit(&actor, audit_action, "success", &id);
            response(&id, StatusCode::OK, json!({"id":target_id,"result":value}))
        }
        _ => fail(
            &id,
            &actor,
            audit_action,
            StatusCode::BAD_GATEWAY,
            "deployment_upstream_unavailable",
        ),
    }
}

fn action_timeout(action: &str) -> Duration {
    if action == "pull" {
        PULL_TIMEOUT
    } else {
        NORMAL_TIMEOUT
    }
}

fn prepare_action(
    g: &Gateway,
    target: &DeploymentTarget,
    action: &str,
    model: &str,
) -> Result<reqwest::RequestBuilder, (StatusCode, &'static str)> {
    let url =
        endpoint(target, action).ok_or((StatusCode::BAD_GATEWAY, "deployment_invalid_url"))?;
    if !g.permits_upstream(&url) {
        return Err((StatusCode::BAD_GATEWAY, "deployment_egress_denied"));
    }
    let payload = match action {
        "pull" => json!({"model":model,"stream":false}),
        "load" => json!({"model":model,"prompt":"","stream":false,"keep_alive":"5m"}),
        "unload" => json!({"model":model,"prompt":"","stream":false,"keep_alive":0}),
        _ => return Err((StatusCode::BAD_REQUEST, "deployment_action_not_found")),
    };
    target
        .authenticated(g.client.post(url).json(&payload))
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "deployment_credential_unavailable",
            )
        })
}

fn job_fingerprint(g: &Gateway, actor: &str, target: &DeploymentTarget) -> Option<String> {
    let key_digest = g.management.as_ref()?.key_digest(actor)?;
    let destination =
        json!({"engine": target.engine, "base_url": target.base_url, "key_env": target.key_env});
    let mut binding = b"sluice.deployment.job.v2\0".to_vec();
    binding.extend_from_slice(destination.to_string().as_bytes());
    binding.extend_from_slice(&key_digest);
    Some(crate::admin_state::revision(&binding))
}

fn job_response(request_id: &str, status: StatusCode, job: Job) -> Response {
    let location = header::HeaderValue::from_str(&format!("/admin/v1/deployment-jobs/{}", job.id))
        .expect("generated deployment job location");
    let mut output = response(request_id, status, json!({"job":job}));
    if status == StatusCode::ACCEPTED {
        output.headers_mut().insert(header::LOCATION, location);
    }
    output
}

pub async fn job_status(
    State(g): State<Arc<Gateway>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let action = "deployment_job_read";
    let (actor, _) = match admin_http::authenticate(&g, &headers, false, &id, action) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let Some(store) = g.deployment_jobs.as_ref() else {
        return fail(
            &id,
            &actor,
            action,
            StatusCode::NOT_FOUND,
            "deployment_jobs_disabled",
        );
    };
    if !valid_job_id(&job_id) {
        return fail(
            &id,
            &actor,
            action,
            StatusCode::NOT_FOUND,
            "deployment_job_not_found",
        );
    }
    match store.lookup(&job_id).await {
        Ok(Some(job)) => {
            audit(&actor, action, "success", &id);
            job_response(&id, StatusCode::OK, job)
        }
        Ok(None) => fail(
            &id,
            &actor,
            action,
            StatusCode::NOT_FOUND,
            "deployment_job_not_found",
        ),
        Err(_) => fail(
            &id,
            &actor,
            action,
            StatusCode::SERVICE_UNAVAILABLE,
            "deployment_jobs_unavailable",
        ),
    }
}

fn valid_job_id(id: &str) -> bool {
    id.strip_prefix("deployment_job_").is_some_and(|suffix| {
        suffix.len() == 32
            && suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Resolution {
    status: String,
}

pub async fn resolve_job(
    State(g): State<Arc<Gateway>>,
    Path(job_id): Path<String>,
    req: Request,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let action = "deployment_job_resolve";
    let (actor, _) = match admin_http::authenticate(&g, req.headers(), true, &id, action) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let Some(store) = g.deployment_jobs.as_ref() else {
        return fail(
            &id,
            &actor,
            action,
            StatusCode::NOT_FOUND,
            "deployment_jobs_disabled",
        );
    };
    if !valid_job_id(&job_id) {
        return fail(
            &id,
            &actor,
            action,
            StatusCode::NOT_FOUND,
            "deployment_job_not_found",
        );
    }
    let bytes = match timeout_at(
        Instant::now() + BODY_TIMEOUT,
        to_bytes(req.into_body(), MAX_BODY),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            return fail(
                &id,
                &actor,
                action,
                StatusCode::BAD_REQUEST,
                "invalid_deployment_resolution",
            );
        }
        Err(_) => {
            return fail(
                &id,
                &actor,
                action,
                StatusCode::REQUEST_TIMEOUT,
                "deployment_body_timeout",
            );
        }
    };
    let outcome = match serde_json::from_slice::<Resolution>(&bytes)
        .as_ref()
        .map(|value| value.status.as_str())
    {
        Ok("succeeded") => "succeeded",
        Ok("failed") => "failed",
        _ => {
            return fail(
                &id,
                &actor,
                action,
                StatusCode::BAD_REQUEST,
                "invalid_deployment_resolution",
            );
        }
    };
    match store.resolve(&job_id, outcome).await {
        Ok(Some(job)) => {
            audit(&actor, action, outcome, &job.id);
            job_response(&id, StatusCode::OK, job)
        }
        Ok(None) => fail(
            &id,
            &actor,
            action,
            StatusCode::NOT_FOUND,
            "deployment_job_not_found",
        ),
        Err(JobError::Conflict) => fail(
            &id,
            &actor,
            action,
            StatusCode::CONFLICT,
            "deployment_job_conflict",
        ),
        Err(_) => fail(
            &id,
            &actor,
            action,
            StatusCode::SERVICE_UNAVAILABLE,
            "deployment_jobs_unavailable",
        ),
    }
}

fn job_request(g: &Gateway, job: &Job) -> Result<reqwest::RequestBuilder, &'static str> {
    let actor = g
        .config
        .management
        .as_ref()
        .and_then(|settings| settings.admins.get(&job.actor))
        .ok_or("administrator_unavailable")?;
    if !actor.allows_write("deployment_enqueue") {
        return Err("insufficient_admin_scope");
    }
    let target = g
        .config
        .deployments
        .get(&job.target)
        .ok_or("deployment_not_found")?;
    if target.engine != Engine::Ollama || !target.managed_models.contains(&job.model) {
        return Err("model_not_managed");
    }
    if job_fingerprint(g, &job.actor, target).as_deref() != Some(job.target_fingerprint.as_str()) {
        return Err("deployment_binding_changed");
    }
    prepare_action(g, target, &job.action, &job.model).map_err(|(_, reason)| reason)
}

pub async fn run_jobs(g: Arc<Gateway>) {
    let Some(store) = g.deployment_jobs.as_ref() else {
        return;
    };
    let shutdown = &g.realtime_cancel;
    while !shutdown.is_cancelled() {
        let claim_deadline = Instant::now() + Duration::from_secs(LEASE_SECONDS as u64);
        let delay = match store.claim().await {
            Ok(Some(job)) => {
                let current = store.lookup(&job.id).await;
                if !matches!(current, Ok(Some(active)) if active.state == "running") {
                    tracing::warn!(event = "deployment_job_claim_unavailable", job_id = %job.id);
                    continue;
                }
                let deadline = claim_deadline.min(Instant::now() + action_timeout(&job.action));
                let outcome = if shutdown.is_cancelled() {
                    "failed"
                } else if Instant::now() >= deadline {
                    "unknown"
                } else {
                    match job_request(&g, &job) {
                        Ok(request) => tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => "unknown",
                            result = timeout_at(deadline, exchange(request)) => match result {
                                Ok(Ok(value)) if value.is_object() && value.get("error").is_none_or(Value::is_null) => "succeeded",
                                _ => "unknown",
                            },
                        },
                        Err(reason) => {
                            tracing::warn!(event = "deployment_job_rejected", job_id = %job.id, reason);
                            "failed"
                        }
                    }
                };
                if store.finish(&job.id, outcome).await.is_err() {
                    tracing::error!(event = "deployment_job_finish_unavailable", job_id = %job.id, outcome);
                } else {
                    audit(&job.actor, "deployment_job_finish", outcome, &job.id);
                }
                continue;
            }
            Ok(None) => Duration::from_secs(1),
            Err(_) => {
                tracing::warn!(event = "deployment_job_queue_unavailable");
                Duration::from_secs(2)
            }
        };
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

async fn exchange(request: reqwest::RequestBuilder) -> Result<Value, ()> {
    let mut upstream = request.send().await.map_err(|_| ())?;
    if !upstream.status().is_success() {
        return Err(());
    }
    if upstream
        .content_length()
        .is_some_and(|n| n > MAX_RESPONSE as u64)
    {
        return Err(());
    }
    let mut body = Vec::new();
    while let Some(chunk) = upstream.chunk().await.map_err(|_| ())? {
        if chunk.len() > MAX_RESPONSE.saturating_sub(body.len()) {
            return Err(());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_targets_and_prefix_paths() {
        let target = DeploymentTarget {
            base_url: "https://example.test/prefix".into(),
            engine: Engine::Ollama,
            key_env: None,
            managed_models: ["qwen2.5:7b".into()].into(),
        };
        assert!(target.validate(&|_| true).is_ok());
        assert_eq!(
            endpoint(&target, "models").unwrap().path(),
            "/prefix/api/tags"
        );
        assert_eq!(
            endpoint(&target, "unload").unwrap().path(),
            "/prefix/api/generate"
        );
        assert!(endpoint(&target, "delete").is_none());
        for url in [
            "https://user:pass@example.test/",
            "https://example.test/?x=1",
            "file:///tmp/x",
        ] {
            let invalid = DeploymentTarget {
                base_url: url.into(),
                managed_models: target.managed_models.clone(),
                engine: Engine::Ollama,
                key_env: None,
            };
            assert!(invalid.validate(&|_| true).is_err());
        }
    }
}
