use crate::{
    admin_http::{Role, audit, authenticate, error, response},
    gateway::Gateway,
    usage_store::{ExtensionError, ExtensionSpec, Store},
};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 256 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && value != "."
        && value != ".."
}

fn endpoint(value: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(value).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    Some(url)
}

fn store(g: &Gateway) -> Option<&Store> {
    g.config.extensions.then_some(g.usage.as_ref()).flatten()
}

fn failure(id: &str, value: ExtensionError) -> Response {
    let (status, code) = match value {
        ExtensionError::Invalid => (StatusCode::BAD_REQUEST, "invalid_extension"),
        ExtensionError::NotFound => (StatusCode::NOT_FOUND, "extension_not_found"),
        ExtensionError::Conflict => (StatusCode::CONFLICT, "extension_conflict"),
        ExtensionError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable"),
    };
    error(id, status, code)
}

fn finished(actor: &str, action: &'static str, id: &str, result: Response) -> Response {
    audit(
        actor,
        action,
        if result.status().is_success() {
            "success"
        } else {
            "failed"
        },
        id,
    );
    result
}

const EXTENSION_LIST: &str = "extension_list";

pub async fn list(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, EXTENSION_LIST) {
        Ok(v) => v,
        Err(e) => return e,
    };
    list_for(g, id, actor).await
}

pub(crate) async fn list_for(g: Arc<Gateway>, id: String, actor: String) -> Response {
    let result = if !g.config.extensions {
        error(&id, StatusCode::NOT_FOUND, "extensions_not_found")
    } else if let Some(store) = store(&g) {
        match timeout_at(Instant::now() + TIMEOUT, store.extensions()).await {
            Ok(Ok(data)) => response(&id, StatusCode::OK, json!({"data":data})),
            Ok(Err(err)) => failure(&id, err),
            Err(_) => error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "extension_unavailable",
            ),
        }
    } else {
        error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "extension_unavailable",
        )
    };
    finished(&actor, EXTENSION_LIST, &id, result)
}

pub async fn view(
    State(g): State<Arc<Gateway>>,
    Path(extension_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "extension_view";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let result = if !g.config.extensions {
        error(&id, StatusCode::NOT_FOUND, "extensions_not_found")
    } else if !valid_id(&extension_id) {
        error(&id, StatusCode::BAD_REQUEST, "invalid_extension")
    } else if let Some(store) = store(&g) {
        match timeout_at(Instant::now() + TIMEOUT, store.extension(&extension_id)).await {
            Ok(Ok(state)) => response(&id, StatusCode::OK, json!(state)),
            Ok(Err(err)) => failure(&id, err),
            Err(_) => error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "extension_unavailable",
            ),
        }
    } else {
        error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "extension_unavailable",
        )
    };
    finished(&actor, ACTION, &id, result)
}

async fn read_json<T: serde::de::DeserializeOwned>(
    req: Request,
    deadline: Instant,
    id: &str,
) -> Result<T, Box<Response>> {
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => {
            return Err(Box::new(error(
                id,
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_extension_body",
            )));
        }
        Err(_) => {
            return Err(Box::new(error(
                id,
                StatusCode::REQUEST_TIMEOUT,
                "extension_timeout",
            )));
        }
    };
    serde_json::from_slice(&body)
        .map_err(|_| Box::new(error(id, StatusCode::BAD_REQUEST, "invalid_extension_body")))
}

pub async fn install(
    State(g): State<Arc<Gateway>>,
    Path((extension_id, version)): Path<(String, String)>,
    req: Request,
) -> Response {
    const ACTION: &str = "extension_install";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let result = install_inner(&g, &extension_id, &version, req, &id).await;
    finished(&actor, ACTION, &id, result)
}

async fn install_inner(
    g: &Gateway,
    extension_id: &str,
    version: &str,
    req: Request,
    id: &str,
) -> Response {
    if !g.config.extensions {
        return error(id, StatusCode::NOT_FOUND, "extensions_not_found");
    }
    if !valid_id(extension_id) || !valid_id(version) {
        return error(id, StatusCode::BAD_REQUEST, "invalid_extension");
    }
    let Some(store) = store(g) else {
        return error(id, StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable");
    };
    let deadline = Instant::now() + TIMEOUT;
    let spec: ExtensionSpec = match read_json(req, deadline, id).await {
        Ok(v) => v,
        Err(e) => return *e,
    };
    let Some(url) = endpoint(&spec.endpoint) else {
        return error(id, StatusCode::BAD_REQUEST, "invalid_extension_endpoint");
    };
    if !g.permits_upstream(&url) {
        return error(id, StatusCode::BAD_REQUEST, "invalid_extension_endpoint");
    }
    match timeout_at(
        deadline,
        store.install_extension(extension_id, version, &spec),
    )
    .await
    {
        Ok(Ok(installed)) => response(id, StatusCode::OK, json!(installed)),
        Ok(Err(err)) => failure(id, err),
        Err(_) => error(id, StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable"),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Activation {
    expected_generation: u64,
    version: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rollback {
    expected_generation: u64,
}

pub async fn activate(
    State(g): State<Arc<Gateway>>,
    Path(extension_id): Path<String>,
    req: Request,
) -> Response {
    change(g, extension_id, req, false).await
}
pub async fn rollback(
    State(g): State<Arc<Gateway>>,
    Path(extension_id): Path<String>,
    req: Request,
) -> Response {
    change(g, extension_id, req, true).await
}
async fn change(g: Arc<Gateway>, extension_id: String, req: Request, rollback: bool) -> Response {
    let action = if rollback {
        "extension_rollback"
    } else {
        "extension_activate"
    };
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, action) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let result = change_inner(&g, &extension_id, req, rollback, &id).await;
    finished(&actor, action, &id, result)
}
async fn change_inner(
    g: &Gateway,
    extension_id: &str,
    req: Request,
    rollback: bool,
    id: &str,
) -> Response {
    if !g.config.extensions {
        return error(id, StatusCode::NOT_FOUND, "extensions_not_found");
    }
    if !valid_id(extension_id) {
        return error(id, StatusCode::BAD_REQUEST, "invalid_extension");
    }
    let Some(store) = store(g) else {
        return error(id, StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable");
    };
    let deadline = Instant::now() + TIMEOUT;
    let result = if rollback {
        let body: Rollback = match read_json(req, deadline, id).await {
            Ok(v) => v,
            Err(e) => return *e,
        };
        timeout_at(
            deadline,
            store.rollback_extension(extension_id, body.expected_generation),
        )
        .await
    } else {
        let body: Activation = match read_json(req, deadline, id).await {
            Ok(v) => v,
            Err(e) => return *e,
        };
        if !valid_id(&body.version) {
            return error(id, StatusCode::BAD_REQUEST, "invalid_extension");
        }
        timeout_at(
            deadline,
            store.activate_extension(extension_id, body.expected_generation, &body.version),
        )
        .await
    };
    match result {
        Ok(Ok(state)) => response(id, StatusCode::OK, json!(state)),
        Ok(Err(err)) => failure(id, err),
        Err(_) => error(id, StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable"),
    }
}

pub async fn invoke(
    State(g): State<Arc<Gateway>>,
    Path(extension_id): Path<String>,
    req: Request,
) -> Response {
    const ACTION: &str = "extension_invoke";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, role) = match authenticate(&g, req.headers(), false, &id, ACTION) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let result = invoke_inner(&g, &extension_id, req, role, &id).await;
    finished(&actor, ACTION, &id, result)
}

async fn invoke_inner(
    g: &Gateway,
    extension_id: &str,
    req: Request,
    role: Role,
    id: &str,
) -> Response {
    if !g.config.extensions {
        return error(id, StatusCode::NOT_FOUND, "extensions_not_found");
    }
    if !valid_id(extension_id) {
        return error(id, StatusCode::BAD_REQUEST, "invalid_extension");
    }
    let Some(store) = store(g) else {
        return error(id, StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable");
    };
    let deadline = Instant::now() + TIMEOUT;
    let active = match timeout_at(deadline, store.active_extension(extension_id)).await {
        Ok(Ok(active)) => active,
        Ok(Err(err)) => return failure(id, err),
        Err(_) => return error(id, StatusCode::SERVICE_UNAVAILABLE, "extension_unavailable"),
    };
    if active.role == Role::Operator && role != Role::Operator {
        return error(id, StatusCode::FORBIDDEN, "insufficient_admin_role");
    }
    let Some(url) = endpoint(&active.endpoint).filter(|url| g.permits_upstream(url)) else {
        return error(id, StatusCode::BAD_GATEWAY, "extension_egress_denied");
    };
    let version_header = match HeaderValue::from_str(&active.version) {
        Ok(value) => value,
        Err(_) => return error(id, StatusCode::BAD_GATEWAY, "extension_invalid_version"),
    };
    let body: Value = match read_json(req, deadline, id).await {
        Ok(v) => v,
        Err(e) => return *e,
    };
    let body = match serde_json::to_vec(&body) {
        Ok(bytes) if bytes.len() <= MAX_BODY => bytes,
        _ => return error(id, StatusCode::PAYLOAD_TOO_LARGE, "invalid_extension_body"),
    };
    let request = g
        .client
        .post(url.clone())
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-request-id", id)
        .header("x-sluice-extension-version", version_header)
        .body(body);
    let mut upstream = match timeout_at(deadline, request.send()).await {
        Ok(Ok(upstream))
            if upstream.status().is_success()
                && upstream.url() == &url
                && upstream
                    .content_length()
                    .is_none_or(|len| len <= MAX_BODY as u64) =>
        {
            upstream
        }
        _ => return error(id, StatusCode::BAD_GATEWAY, "extension_upstream_failed"),
    };
    let mut bytes = Vec::new();
    loop {
        match timeout_at(deadline, upstream.chunk()).await {
            Ok(Ok(Some(chunk))) if chunk.len() <= MAX_BODY.saturating_sub(bytes.len()) => {
                bytes.extend_from_slice(&chunk)
            }
            Ok(Ok(None)) => break,
            _ => return error(id, StatusCode::BAD_GATEWAY, "extension_upstream_failed"),
        }
    }
    let result: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return error(id, StatusCode::BAD_GATEWAY, "extension_upstream_failed"),
    };
    response(
        id,
        StatusCode::OK,
        json!({"id":extension_id,"version":active.version,"result":result}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn endpoints_and_identifiers_are_safe() {
        assert!(endpoint("https://example.test/hook").is_some());
        for value in [
            "https://user@example.test/hook",
            "https://example.test/hook?secret=1",
            "https://example.test/hook#fragment",
            "file:///tmp/hook",
        ] {
            assert!(endpoint(value).is_none());
        }
        assert!(valid_id("sample-v1"));
        assert!(!valid_id("../secret"));
    }
}
