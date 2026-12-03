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
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 4096;
const MAX_RESPONSE: usize = 2 * 1024 * 1024;
const NORMAL_TIMEOUT: Duration = Duration::from_secs(20);
const PULL_TIMEOUT: Duration = Duration::from_secs(300);
const BODY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeploymentTarget {
    pub base_url: String,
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
    pub fn validate(&self) -> Result<(), String> {
        self.base_url()?;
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
}
fn endpoint(target: &DeploymentTarget, action: &str) -> Option<reqwest::Url> {
    let mut url = target.base_url().ok()?;
    let part = match action {
        "models" => "tags",
        "running" => "ps",
        "pull" => "pull",
        "load" | "unload" => "generate",
        _ => return None,
    };
    {
        let mut segments = url.path_segments_mut().ok()?;
        segments.pop_if_empty();
        segments.extend(["api", part]);
    }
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
        .map(|(id, target)| json!({"id":id,"managed_models":target.managed_models}))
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
    if !matches!(action.as_str(), "models" | "running") {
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
            StatusCode::BAD_GATEWAY,
            "deployment_invalid_url",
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
    let request = g.client.get(url);
    let result = timeout_at(deadline, exchange(request)).await;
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
    let result = timeout_at(deadline, exchange(g.client.post(url).json(&payload))).await;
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
            managed_models: ["qwen2.5:7b".into()].into(),
        };
        assert!(target.validate().is_ok());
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
            };
            assert!(invalid.validate().is_err());
        }
    }
}
