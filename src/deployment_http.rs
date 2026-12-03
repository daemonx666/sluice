use crate::{
    admin_http::{self, audit, error, response},
    gateway::Gateway,
};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode},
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
    Path((target_id, action)): Path<(String, String)>,
    req: Request,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) =
        match admin_http::authenticate(&g, req.headers(), true, &id, "deployment_modify") {
            Ok(value) => value,
            Err(response) => return response,
        };
    if !matches!(action.as_str(), "pull" | "load" | "unload") {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::NOT_FOUND,
            "deployment_action_not_found",
        );
    }
    let Some(target) = g.config.deployments.get(&target_id) else {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::NOT_FOUND,
            "deployment_not_found",
        );
    };
    if target.engine != Engine::Ollama {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::NOT_IMPLEMENTED,
            "deployment_action_unsupported",
        );
    }
    if req.uri().query().is_some() {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::BAD_REQUEST,
            "invalid_deployment_query",
        );
    }
    let deadline = Instant::now()
        + if action == "pull" {
            PULL_TIMEOUT
        } else {
            NORMAL_TIMEOUT
        };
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
                "deployment_modify",
                StatusCode::BAD_REQUEST,
                "invalid_deployment_body",
            );
        }
        Err(_) => {
            return fail(
                &id,
                &actor,
                "deployment_modify",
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
                "deployment_modify",
                StatusCode::BAD_REQUEST,
                "invalid_deployment_body",
            );
        }
    };
    if !target.managed_models.contains(&input.model) {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::FORBIDDEN,
            "model_not_managed",
        );
    }
    if !valid_model(&input.model) {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::BAD_REQUEST,
            "invalid_deployment_body",
        );
    }
    let Some(url) = endpoint(target, &action) else {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::BAD_GATEWAY,
            "deployment_invalid_url",
        );
    };
    if !g.permits_upstream(&url) {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::BAD_GATEWAY,
            "deployment_egress_denied",
        );
    }
    let payload = match action.as_str() {
        "pull" => json!({"model":input.model,"stream":false}),
        "load" => json!({"model":input.model,"prompt":"","stream":false,"keep_alive":"5m"}),
        "unload" => json!({"model":input.model,"prompt":"","stream":false,"keep_alive":0}),
        _ => unreachable!(),
    };
    let Ok(request) = target.authenticated(g.client.post(url).json(&payload)) else {
        return fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::SERVICE_UNAVAILABLE,
            "deployment_credential_unavailable",
        );
    };
    let result = timeout_at(deadline, exchange(request)).await;
    match result {
        Ok(Ok(value)) => {
            audit(&actor, "deployment_modify", "success", &id);
            response(&id, StatusCode::OK, json!({"id":target_id,"result":value}))
        }
        _ => fail(
            &id,
            &actor,
            "deployment_modify",
            StatusCode::BAD_GATEWAY,
            "deployment_upstream_unavailable",
        ),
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
