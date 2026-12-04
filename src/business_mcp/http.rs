//! Streamable HTTP entry for business MCP callers.
use super::{Runtime, call, config::Principal, session};
use crate::{
    admin_http,
    gateway::Gateway,
    mcp_http::{self, accepts, content_type, valid_id, valid_message, valid_response},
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
use tokio::time::{timeout, timeout_at};

const BODY_TIMEOUT: Duration = Duration::from_secs(15);
const IDENTITY_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_SESSION_HEADER: usize = 128;

/// A caller authenticated with a gateway Bearer key. Administrator keys and
/// administrator OAuth tokens are never accepted here.
pub(super) struct Caller {
    pub name: String,
    pub identity: crate::traffic::Identity,
    pub digest: Option<crate::auth::IssuedKeyDigest>,
}

impl Caller {
    pub fn principal(&self) -> Principal<'_> {
        Principal {
            caller: &self.name,
            team: self.identity.team.as_deref(),
            member: self.identity.member.as_deref(),
            key: &self.identity.key,
        }
    }
}

fn tagged(id: &str, mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(value) = id.parse() {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

pub(super) fn empty(id: &str, status: StatusCode) -> Response {
    tagged(id, status.into_response())
}

pub(super) fn error_body(rpc_id: Value, code: i32, message: &str, data: Option<Value>) -> Value {
    let mut error = json!({"code":code,"message":message});
    if let Some(data) = data {
        error["data"] = data;
    }
    json!({"jsonrpc":"2.0","id":rpc_id,"error":error})
}

pub(super) fn json_response(id: &str, status: StatusCode, body: Value) -> Response {
    tagged(id, (status, Json(body)).into_response())
}

pub(super) fn rpc_error(
    id: &str,
    status: StatusCode,
    rpc_id: Value,
    code: i32,
    message: &str,
) -> Response {
    json_response(id, status, error_body(rpc_id, code, message, None))
}

pub(super) fn rpc_result(id: &str, rpc_id: Value, result: Value) -> Response {
    tagged(
        id,
        Json(json!({"jsonrpc":"2.0","id":rpc_id,"result":result})).into_response(),
    )
}

fn invalid_params(id: &str, rpc_id: Value, message: &str) -> Response {
    rpc_error(id, StatusCode::OK, rpc_id, -32602, message)
}

/// Rejections that happen before a request is parsed carry no JSON-RPC id.
fn http_error(id: &str, status: StatusCode, code: i32, message: &str) -> Response {
    rpc_error(id, status, Value::Null, code, message)
}

fn unauthorized(id: &str) -> Response {
    tracing::info!(
        event = "business_mcp_access",
        request_id = id,
        result = "unauthorized"
    );
    let mut response = http_error(id, StatusCode::UNAUTHORIZED, -32001, "Invalid credential");
    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}

async fn authenticate(g: &Gateway, headers: &HeaderMap, id: &str) -> Result<Caller, Response> {
    let unavailable = || {
        http_error(
            id,
            StatusCode::SERVICE_UNAVAILABLE,
            -32003,
            "Identity is unavailable",
        )
    };
    let identified = timeout(IDENTITY_TIMEOUT, g.auth.identify(headers))
        .await
        .map_err(|_| unavailable())?;
    let name = identified.ok_or_else(|| unauthorized(id))?;
    let digest = g.auth.issued_key_digest(headers, None);
    let identity = match timeout(IDENTITY_TIMEOUT, g.auth.traffic_identity(name, digest)).await {
        Ok(Ok(identity)) => identity,
        _ => return Err(unavailable()),
    };
    Ok(Caller {
        name: name.to_owned(),
        identity,
        digest,
    })
}

/// Common checks for every method: node enabled, no resumption, allowed origin.
fn gate<'a>(g: &'a Gateway, headers: &HeaderMap, id: &str) -> Result<&'a Arc<Runtime>, Response> {
    let Some(runtime) = g.business_mcp.as_ref() else {
        return Err(empty(id, StatusCode::NOT_FOUND));
    };
    if headers.contains_key("last-event-id") {
        return Err(http_error(
            id,
            StatusCode::BAD_REQUEST,
            -32600,
            "Stream resumption is not supported",
        ));
    }
    if let Some(origin) = headers.get(header::ORIGIN)
        && !origin
            .to_str()
            .is_ok_and(|origin| runtime.config.allowed_origins.contains(origin))
    {
        return Err(empty(id, StatusCode::FORBIDDEN));
    }
    Ok(runtime)
}

fn session_header(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut values = headers.get_all("mcp-session-id").iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return if headers.contains_key("mcp-session-id") {
            Err(())
        } else {
            Ok(None)
        };
    };
    let value = value.to_str().map_err(|_| ())?;
    if value.is_empty()
        || value.len() > MAX_SESSION_HEADER
        || !value.bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return Err(());
    }
    Ok(Some(value))
}

fn require_session(
    runtime: &Runtime,
    headers: &HeaderMap,
    caller: &Caller,
    version: Option<&'static str>,
    id: &str,
) -> Result<Arc<session::Session>, Response> {
    let sid = match session_header(headers) {
        Ok(Some(sid)) => sid,
        Ok(None) => {
            return Err(http_error(
                id,
                StatusCode::BAD_REQUEST,
                -32600,
                "Mcp-Session-Id is required",
            ));
        }
        Err(()) => {
            return Err(http_error(
                id,
                StatusCode::BAD_REQUEST,
                -32600,
                "Invalid Mcp-Session-Id",
            ));
        }
    };
    // A session of another identity looks exactly like an unknown one.
    let Some(session) = runtime
        .sessions
        .get(sid, &caller.name, &caller.identity.key)
    else {
        return Err(http_error(
            id,
            StatusCode::NOT_FOUND,
            -32001,
            "Session not found; initialize again",
        ));
    };
    if version.is_some_and(|version| version != session.version) {
        return Err(http_error(
            id,
            StatusCode::BAD_REQUEST,
            -32600,
            "MCP-Protocol-Version does not match the session",
        ));
    }
    Ok(session)
}

fn limited(id: &str, rpc_id: Value) -> Response {
    let mut response = rpc_error(
        id,
        StatusCode::TOO_MANY_REQUESTS,
        rpc_id,
        -32000,
        "Too many control requests",
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
    response
}

pub async fn get(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(response) = gate(&g, &headers, &id) {
        return response;
    }
    if let Err(response) = authenticate(&g, &headers, &id).await {
        return response;
    }
    // There is no standalone server-to-client stream.
    let mut response = empty(&id, StatusCode::METHOD_NOT_ALLOWED);
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("POST, DELETE"));
    response
}

pub async fn delete(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let runtime = match gate(&g, &headers, &id) {
        Ok(runtime) => runtime,
        Err(response) => return response,
    };
    let caller = match authenticate(&g, &headers, &id).await {
        Ok(caller) => caller,
        Err(response) => return response,
    };
    // Only authenticated requests may trigger the idle-session sweep.
    runtime.sweep();
    let version = match mcp_http::version_header(&headers) {
        Ok(version) => version,
        Err(()) => {
            return http_error(
                &id,
                StatusCode::BAD_REQUEST,
                -32600,
                "Unsupported protocol version",
            );
        }
    };
    let session = match require_session(runtime, &headers, &caller, version, &id) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if let Some(session) = runtime
        .sessions
        .remove(&session.id, &caller.name, &caller.identity.key)
    {
        runtime.retire(session);
    }
    empty(&id, StatusCode::NO_CONTENT)
}

pub async fn post(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (parts, body) = req.into_parts();
    let headers = &parts.headers;
    let runtime = match gate(&g, headers, &id) {
        Ok(runtime) => runtime,
        Err(response) => return response,
    };
    let caller = match authenticate(&g, headers, &id).await {
        Ok(caller) => caller,
        Err(response) => return response,
    };
    runtime.sweep();
    let version = match mcp_http::version_header(headers) {
        Ok(version) => version,
        Err(()) => {
            return http_error(
                &id,
                StatusCode::BAD_REQUEST,
                -32600,
                "Unsupported protocol version",
            );
        }
    };
    if !accepts(headers) {
        return empty(&id, StatusCode::NOT_ACCEPTABLE);
    }
    if !content_type(headers) {
        return empty(&id, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let deadline = tokio::time::Instant::now() + BODY_TIMEOUT;
    let bytes = match timeout_at(deadline, to_bytes(body, runtime.config.max_request_bytes)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return empty(&id, StatusCode::PAYLOAD_TOO_LARGE),
        Err(_) => return empty(&id, StatusCode::REQUEST_TIMEOUT),
    };
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return http_error(&id, StatusCode::BAD_REQUEST, -32700, "Parse error");
    };
    if valid_response(&value) {
        // This server sends no requests, so a client reply is simply ignored.
        return empty(&id, StatusCode::ACCEPTED);
    }
    if !valid_message(&value) {
        return http_error(&id, StatusCode::BAD_REQUEST, -32600, "Invalid Request");
    }
    let method = value
        .get("method")
        .and_then(Value::as_str)
        .expect("validated");
    let params = value.get("params");
    let key = caller.identity.key.as_str();

    let Some(rpc_id) = value.get("id").cloned() else {
        let session = match require_session(runtime, headers, &caller, version, &id) {
            Ok(session) => session,
            Err(response) => return response,
        };
        if !runtime.control_allowed(key) {
            return limited(&id, Value::Null);
        }
        match method {
            "notifications/initialized" => session.mark_initialized(),
            "notifications/cancelled" => {
                if let Some(target) = params
                    .and_then(|params| params.get("requestId"))
                    .filter(|target| valid_id(target))
                {
                    // Only this session's own in-flight requests are reachable.
                    session.cancel(&call::request_key(target));
                }
            }
            _ => {}
        }
        return empty(&id, StatusCode::ACCEPTED);
    };

    if method == "initialize" {
        if headers.contains_key("mcp-session-id") {
            return http_error(
                &id,
                StatusCode::BAD_REQUEST,
                -32600,
                "initialize must not carry a session",
            );
        }
        if !runtime.control_allowed(key) {
            return limited(&id, rpc_id);
        }
        let Ok(negotiated) = mcp_http::negotiate(params) else {
            return invalid_params(&id, rpc_id, "Invalid params");
        };
        let created = runtime.sessions.create(
            &caller.name,
            key,
            negotiated,
            runtime.config.max_sessions,
            runtime.config.max_sessions_per_key,
            caller.digest,
        );
        let session = match created {
            Ok(session) => session,
            Err(error) => {
                tracing::info!(event = "business_mcp_session_rejected", request_id = %id, reason = ?error);
                return rpc_error(
                    &id,
                    StatusCode::SERVICE_UNAVAILABLE,
                    rpc_id,
                    -32000,
                    "Session capacity reached",
                );
            }
        };
        let mut response = rpc_result(
            &id,
            rpc_id,
            json!({"protocolVersion":negotiated,
                "capabilities":{"tools":{"listChanged":false}},
                "serverInfo":{"name":"sluice-business-mcp","version":env!("CARGO_PKG_VERSION")}}),
        );
        if let Ok(value) = HeaderValue::from_str(&session.id) {
            response.headers_mut().insert("mcp-session-id", value);
        }
        return response;
    }

    let session = match require_session(runtime, headers, &caller, version, &id) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if method != "tools/call" && !runtime.control_allowed(key) {
        return limited(&id, rpc_id);
    }
    match method {
        "ping" => {
            if params.is_some_and(|params| !params.is_object()) {
                return invalid_params(&id, rpc_id, "Invalid params");
            }
            rpc_result(&id, rpc_id, json!({}))
        }
        "tools/list" | "tools/call" if !session.initialized() => rpc_error(
            &id,
            StatusCode::OK,
            rpc_id,
            -32600,
            "Session is not initialized",
        ),
        "tools/list" => list(runtime, &caller, params, rpc_id, &id).await,
        "tools/call" => {
            let Some(params) = params.filter(|params| params.is_object()) else {
                return invalid_params(&id, rpc_id, "Invalid params");
            };
            call::tools_call(
                call::Request {
                    g: &g,
                    runtime,
                    caller: &caller,
                    session,
                    rpc_id,
                    request_id: id,
                },
                params,
            )
            .await
        }
        _ => rpc_error(&id, StatusCode::OK, rpc_id, -32601, "Method not found"),
    }
}

async fn list(
    runtime: &Arc<Runtime>,
    caller: &Caller,
    params: Option<&Value>,
    rpc_id: Value,
    id: &str,
) -> Response {
    let who = caller.principal();
    let mut cursor = None;
    if let Some(params) = params {
        let Some(object) = params.as_object() else {
            return invalid_params(id, rpc_id, "Invalid params");
        };
        if object.keys().any(|key| key != "cursor" && key != "_meta") {
            return invalid_params(id, rpc_id, "Invalid params");
        }
        match object.get("cursor") {
            None => {}
            Some(Value::String(text)) => match runtime.verify_cursor(&who, text) {
                Some(after) => cursor = Some(after),
                None => return invalid_params(id, rpc_id, "Invalid cursor"),
            },
            Some(_) => return invalid_params(id, rpc_id, "Invalid params"),
        }
    }
    // Re-verify stale services so a drifted tool disappears from the list.
    let stale: Vec<&str> = runtime
        .config
        .services
        .iter()
        .filter(|(service, approved)| {
            approved.tools.values().any(|tool| tool.permits(&who)) && runtime.stale(service)
        })
        .map(|(service, _)| service.as_str())
        .collect();
    futures_util::future::join_all(stale.into_iter().map(|service| runtime.refresh(service))).await;
    let size = runtime.config.list_page_size;
    let mut page: Vec<_> = runtime
        .visible(&who)
        .into_iter()
        .filter(|(name, _)| cursor.as_deref().is_none_or(|after| *name > after))
        .take(size + 1)
        .collect();
    let more = page.len() > size;
    page.truncate(size);
    let next = more
        .then(|| page.last().map(|(name, _)| runtime.sign_cursor(&who, name)))
        .flatten();
    let tools: Vec<Value> = page
        .iter()
        .map(|(name, tool)| {
            let mut entry = json!({"name":name,"description":tool.description,
                "inputSchema":tool.input_schema});
            if let Some(output) = &tool.output_schema {
                entry["outputSchema"] = output.clone();
            }
            entry
        })
        .collect();
    let mut result = json!({"tools":tools});
    if let Some(next) = next {
        result["nextCursor"] = json!(next);
    }
    rpc_result(id, rpc_id, result)
}

/// Durable call records, for reconciling calls whose result is unknown.
pub async fn calls(
    State(g): State<Arc<Gateway>>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match admin_http::authenticate(&g, &headers, false, &id, "business_mcp_calls")
    {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    let limit = match query.get("limit").map(|limit| limit.parse::<usize>()) {
        None => 100,
        Some(Ok(limit)) if (1..=1000).contains(&limit) => limit,
        Some(_) => return admin_http::error(&id, StatusCode::BAD_REQUEST, "invalid_limit"),
    };
    let unknown_only = match query.get("unknown").map(String::as_str) {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => return admin_http::error(&id, StatusCode::BAD_REQUEST, "invalid_filter"),
    };
    let Some(store) = g.usage.as_ref().filter(|_| g.business_mcp.is_some()) else {
        return admin_http::error(
            &id,
            StatusCode::NOT_FOUND,
            "business_mcp_records_unavailable",
        );
    };
    match store
        .business_calls(query.get("caller").cloned(), unknown_only, limit)
        .await
    {
        Ok(records) => {
            admin_http::audit(&actor, "business_mcp_calls", "success", &id);
            admin_http::response(&id, StatusCode::OK, json!({"data":records}))
        }
        Err(()) => admin_http::error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "business_mcp_records_unavailable",
        ),
    }
}

/// Read-only service and tool state for administrators.
pub async fn status(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match admin_http::authenticate(&g, &headers, false, &id, "business_mcp_status")
    {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    admin_http::audit(&actor, "business_mcp_status", "success", &id);
    let body = g
        .business_mcp
        .as_ref()
        .map_or_else(|| json!({"enabled":false,"services":[]}), |rt| rt.status());
    admin_http::response(&id, StatusCode::OK, body)
}
