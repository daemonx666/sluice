use crate::{
    admin_http,
    gateway::Gateway,
    mcp_oauth::{self, Access, Error as OAuthError, OAuth},
    mcp_tools::{self, ToolError},
};
use axum::{
    Json,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(15);
const LATEST: &str = "2025-11-25";
const SUPPORTED: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];

fn tagged(id: &str, mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert("x-request-id", id.parse().expect("UUID"));
    response
}
fn empty(id: &str, status: StatusCode) -> Response {
    tagged(id, status.into_response())
}
fn rpc_error(
    id: &str,
    status: StatusCode,
    rpc_id: Value,
    code: i32,
    message: &'static str,
) -> Response {
    tagged(
        id,
        (
            status,
            Json(json!({"jsonrpc":"2.0","id":rpc_id,"error":{"code":code,"message":message}})),
        )
            .into_response(),
    )
}
fn rpc_result(id: &str, rpc_id: Value, result: Value) -> Response {
    tagged(
        id,
        Json(json!({"jsonrpc":"2.0","id":rpc_id,"result":result})).into_response(),
    )
}
fn enabled(g: &Gateway) -> bool {
    g.config
        .management
        .as_ref()
        .is_some_and(|settings| settings.mcp)
}
fn oauth(g: &Gateway) -> Option<&OAuth> {
    g.management.as_ref()?.mcp_oauth.as_ref()
}

fn auth_failure(g: &Gateway, id: &str, actor: &str, error: OAuthError) -> Response {
    let (status, code) = match error {
        OAuthError::Missing | OAuthError::Invalid => (
            StatusCode::UNAUTHORIZED,
            if oauth(g).is_some() {
                "invalid_mcp_credential"
            } else {
                "invalid_admin_key"
            },
        ),
        OAuthError::Scope(_) => (StatusCode::FORBIDDEN, "insufficient_scope"),
        OAuthError::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "oauth_introspection_unavailable",
        ),
    };
    admin_http::audit(actor, "mcp_access", code, id);
    let mut response = admin_http::error(id, status, code);
    if let Some(challenge) = oauth(g)
        .and_then(|oauth| oauth.challenge(error))
        .or_else(|| {
            (status == StatusCode::UNAUTHORIZED).then(|| HeaderValue::from_static("Bearer"))
        })
    {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, challenge);
    }
    response
}

async fn authenticate(g: &Gateway, headers: &HeaderMap, id: &str) -> Result<Access, Response> {
    if let Some((actor, role)) = g
        .management
        .as_ref()
        .and_then(|auth| auth.identify(headers))
    {
        return Ok(Access::key(actor.to_owned(), role));
    }
    let token = admin_http::bearer(headers)
        .ok_or_else(|| auth_failure(g, id, "unknown", OAuthError::Missing))?;
    let oauth = oauth(g).ok_or_else(|| auth_failure(g, id, "unknown", OAuthError::Invalid))?;
    oauth
        .identify(g, token)
        .await
        .map_err(|error| auth_failure(g, id, "unknown", error))
}

pub async fn metadata(State(g): State<Arc<Gateway>>) -> Response {
    if enabled(&g)
        && let Some(oauth) = oauth(&g)
    {
        return admin_http::response(
            &uuid::Uuid::new_v4().to_string(),
            StatusCode::OK,
            oauth.metadata(g.config.extensions),
        );
    }
    StatusCode::NOT_FOUND.into_response()
}
fn valid_version(headers: &HeaderMap) -> bool {
    let mut versions = headers.get_all("mcp-protocol-version").iter();
    match (versions.next(), versions.next()) {
        (None, None) => true,
        (Some(value), None) => value.to_str().ok().is_some_and(|v| SUPPORTED.contains(&v)),
        _ => false,
    }
}
fn accepts(headers: &HeaderMap) -> bool {
    let values = headers.get_all(header::ACCEPT);
    if values.iter().next().is_none() {
        return true;
    }
    let mut json_best: Option<(u8, f32)> = None;
    let mut sse_best: Option<(u8, f32)> = None;
    for value in values {
        let Ok(value) = value.to_str() else {
            return false;
        };
        for media in value.split(',') {
            let mut parts = media.trim().split(';');
            let name = parts.next().unwrap_or("").trim().to_ascii_lowercase();
            let mut quality = 1.0_f32;
            for param in parts {
                let (key, value) = match param.trim().split_once('=') {
                    Some(v) => v,
                    None => continue,
                };
                if key.trim().eq_ignore_ascii_case("q") {
                    let Ok(q) = value.trim().parse::<f32>() else {
                        return false;
                    };
                    if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                        return false;
                    }
                    quality = q;
                }
            }
            let rank = |specific: &str, category: &str| {
                if name == specific {
                    2
                } else if name == category {
                    1
                } else if name == "*/*" {
                    0
                } else {
                    255
                }
            };
            for (slot, specific, category) in [
                (&mut json_best, "application/json", "application/*"),
                (&mut sse_best, "text/event-stream", "text/*"),
            ] {
                let rank = rank(specific, category);
                if rank != 255
                    && slot.is_none_or(|(old, q)| rank > old || (rank == old && quality > q))
                {
                    *slot = Some((rank, quality));
                }
            }
        }
    }
    json_best.is_some_and(|(_, q)| q > 0.0) && sse_best.is_some_and(|(_, q)| q > 0.0)
}
fn content_type(headers: &HeaderMap) -> bool {
    let mut items = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = items.next() else {
        return false;
    };
    if items.next().is_some() {
        return false;
    }
    let Ok(value) = value.to_str() else {
        return false;
    };
    let mut parts = value.split(';');
    if !parts
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("application/json")
    {
        return false;
    }
    for part in parts {
        let Some((key, value)) = part.trim().split_once('=') else {
            return false;
        };
        if !key.trim().eq_ignore_ascii_case("charset")
            || !value.trim().trim_matches('"').eq_ignore_ascii_case("utf-8")
        {
            return false;
        }
    }
    true
}
fn valid_id(value: &Value) -> bool {
    value.as_str().is_some() || value.as_i64().is_some() || value.as_u64().is_some()
}
fn valid_response(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || !object.get("id").is_some_and(valid_id)
        || object.contains_key("method")
    {
        return false;
    }
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "jsonrpc" | "id" | "result" | "error"))
    {
        return false;
    }
    match (object.get("result"), object.get("error")) {
        (Some(_), None) => true,
        (None, Some(error)) => error.as_object().is_some_and(|v| {
            v.get("code").and_then(Value::as_i64).is_some()
                && v.get("message").and_then(Value::as_str).is_some()
        }),
        _ => false,
    }
}
fn valid_message(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
        && object
            .get("method")
            .and_then(Value::as_str)
            .is_some_and(|method| !method.is_empty())
        && object
            .keys()
            .all(|key| matches!(key.as_str(), "jsonrpc" | "id" | "method" | "params"))
        && object.get("id").is_none_or(valid_id)
        && object
            .get("params")
            .is_none_or(|params| params.is_object() || params.is_array())
}
fn initialize(params: Option<&Value>) -> Result<Value, ()> {
    let object = params.and_then(Value::as_object).ok_or(())?;
    let requested = object
        .get("protocolVersion")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(())?;
    if !object.get("capabilities").is_some_and(Value::is_object) {
        return Err(());
    }
    let info = object
        .get("clientInfo")
        .and_then(Value::as_object)
        .ok_or(())?;
    if info
        .get("name")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
        || info
            .get("version")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err(());
    }
    Ok(
        json!({"protocolVersion":if SUPPORTED.contains(&requested) {requested} else {LATEST},
        "capabilities":{"tools":{"listChanged":false}},"serverInfo":{"name":"sluice-admin","version":env!("CARGO_PKG_VERSION")}}),
    )
}

pub async fn get(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if headers.contains_key(header::ORIGIN) {
        return empty(&id, StatusCode::FORBIDDEN);
    }
    if !enabled(&g) {
        return empty(&id, StatusCode::NOT_FOUND);
    }
    if let Err(response) = authenticate(&g, &headers, &id).await {
        return response;
    }
    if !valid_version(&headers) {
        return empty(&id, StatusCode::BAD_REQUEST);
    }
    let mut response = empty(&id, StatusCode::METHOD_NOT_ALLOWED);
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("POST"));
    response
}

pub async fn post(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let deadline = Instant::now() + TIMEOUT;
    if req.headers().contains_key(header::ORIGIN) {
        return empty(&id, StatusCode::FORBIDDEN);
    }
    if !enabled(&g) {
        return empty(&id, StatusCode::NOT_FOUND);
    }
    let access = match authenticate(&g, req.headers(), &id).await {
        Ok(access) => access,
        Err(response) => return response,
    };
    if !valid_version(req.headers()) {
        return empty(&id, StatusCode::BAD_REQUEST);
    }
    if !accepts(req.headers()) {
        return empty(&id, StatusCode::NOT_ACCEPTABLE);
    }
    if !content_type(req.headers()) {
        return empty(&id, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return empty(&id, StatusCode::PAYLOAD_TOO_LARGE),
        Err(_) => return empty(&id, StatusCode::REQUEST_TIMEOUT),
    };
    let value: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => {
            return rpc_error(
                &id,
                StatusCode::BAD_REQUEST,
                Value::Null,
                -32700,
                "Parse error",
            );
        }
    };
    if valid_response(&value) {
        return empty(&id, StatusCode::ACCEPTED);
    }
    if !valid_message(&value) {
        return rpc_error(
            &id,
            StatusCode::BAD_REQUEST,
            Value::Null,
            -32600,
            "Invalid Request",
        );
    }
    let Some(rpc_id) = value.get("id").cloned() else {
        return empty(&id, StatusCode::ACCEPTED);
    };
    let method = value
        .get("method")
        .and_then(Value::as_str)
        .expect("validated");
    let params = value.get("params");
    let result = match method {
        "initialize" => match initialize(params) {
            Ok(v) => v,
            Err(()) => return rpc_error(&id, StatusCode::OK, rpc_id, -32602, "Invalid params"),
        },
        "ping" => {
            if params.is_some_and(|v| !v.is_object()) {
                return rpc_error(&id, StatusCode::OK, rpc_id, -32602, "Invalid params");
            }
            json!({})
        }
        "tools/list" => {
            if params.is_some_and(|v| !v.is_object() || v.get("cursor").is_some()) {
                return rpc_error(&id, StatusCode::OK, rpc_id, -32602, "Invalid params");
            }
            mcp_tools::list(&g, &access)
        }
        "tools/call" => {
            let Some(params) = params.filter(|v| v.is_object()) else {
                return rpc_error(&id, StatusCode::OK, rpc_id, -32602, "Invalid params");
            };
            if let Some(scope) = params
                .get("name")
                .and_then(Value::as_str)
                .and_then(mcp_oauth::tool_scope)
                && !access.allows(scope)
            {
                return auth_failure(&g, &id, &access.actor, OAuthError::Scope(scope));
            }
            match timeout_at(
                deadline,
                mcp_tools::call(Arc::clone(&g), id.clone(), access, params.clone()),
            )
            .await
            {
                Ok(Ok(result)) => result,
                Ok(Err(ToolError::Unknown | ToolError::InvalidArguments)) => {
                    return rpc_error(&id, StatusCode::OK, rpc_id, -32602, "Invalid params");
                }
                Ok(Err(ToolError::Unavailable)) | Err(_) => {
                    return rpc_error(&id, StatusCode::OK, rpc_id, -32603, "Internal error");
                }
            }
        }
        _ => return rpc_error(&id, StatusCode::OK, rpc_id, -32601, "Method not found"),
    };
    rpc_result(&id, rpc_id, result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rpc_and_accept_validation() {
        assert!(valid_message(
            &json!({"jsonrpc":"2.0","id":1,"method":"ping"})
        ));
        assert!(valid_message(
            &json!({"jsonrpc":"2.0","method":"notifications/initialized"})
        ));
        assert!(!valid_message(
            &json!({"jsonrpc":"2.0","id":null,"method":"ping"})
        ));
        assert!(valid_response(
            &json!({"jsonrpc":"2.0","id":"x","result":{}})
        ));
        assert!(!valid_response(
            &json!({"jsonrpc":"2.0","id":1,"error":{},"result":{}})
        ));
        let mut headers = HeaderMap::new();
        assert!(accepts(&headers));
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        assert!(accepts(&headers));
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("*/*, application/json;q=0"),
        );
        assert!(!accepts(&headers));
    }
}
