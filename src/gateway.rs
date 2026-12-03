use crate::{
    audit::Audit,
    auth::Auth,
    capabilities::{Protocol, Requirements},
    config::Config,
    protocol::Operation,
    routing::{NoRoute, RouteRequest, Routing, Scope},
    routing_policy::SessionKey,
    stream,
    traffic::Limited,
};
use axum::{
    Json,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    error::Error,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::time::{Instant, timeout_at};

const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_ATTEMPTS: usize = 4;
const TOTAL: Duration = Duration::from_secs(90);
const FIRST: Duration = Duration::from_secs(10);

pub struct Gateway {
    pub(crate) config: Config,
    auth: Auth,
    pub(crate) routing: Routing,
    pub(crate) client: reqwest::Client,
}

impl Gateway {
    pub fn new(config: Config) -> Result<Self, Box<dyn Error>> {
        let auth = Auth::load(&config)?;
        let routing = Routing::new(&config)?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            config,
            auth,
            routing,
            client,
        })
    }
}

fn tagged(mut response: Response, id: &str) -> Response {
    response
        .headers_mut()
        .insert("x-request-id", id.parse().expect("generated UUID"));
    response
}

fn reject(audit: &mut Audit, status: StatusCode, code: &'static str) -> Response {
    audit.finish(status.as_u16(), code);
    let kind = if status.is_client_error() {
        "invalid_request_error"
    } else {
        "gateway_error"
    };
    let body = Json(error_body(audit.protocol, status, code, kind));
    tagged((status, body).into_response(), &audit.id)
}

fn error_body(protocol: Protocol, status: StatusCode, code: &str, kind: &str) -> Value {
    use StatusCode as S;
    match protocol {
        Protocol::Messages => {
            let error_type = match status {
                S::UNAUTHORIZED => "authentication_error",
                S::NOT_FOUND => "not_found_error",
                S::TOO_MANY_REQUESTS => "rate_limit_error",
                S::SERVICE_UNAVAILABLE => "overloaded_error",
                _ if status.is_client_error() => "invalid_request_error",
                _ => "api_error",
            };
            json!({"type":"error","error":{"type":error_type,"message":code}})
        }
        Protocol::Gemini => {
            let status_name = match status {
                S::UNAUTHORIZED => "UNAUTHENTICATED",
                S::NOT_FOUND => "NOT_FOUND",
                S::TOO_MANY_REQUESTS => "RESOURCE_EXHAUSTED",
                S::SERVICE_UNAVAILABLE => "UNAVAILABLE",
                S::GATEWAY_TIMEOUT => "DEADLINE_EXCEEDED",
                S::CONFLICT => "FAILED_PRECONDITION",
                _ if status.is_client_error() => "INVALID_ARGUMENT",
                _ => "INTERNAL",
            };
            json!({"error":{"code":status.as_u16(),"message":code,"status":status_name}})
        }
        _ => json!({"error":{"message":code,"type":kind,"code":code,"param":null}}),
    }
}

fn traffic_rejection(audit: &mut Audit, limit: Limited) -> Response {
    tracing::info!(event="traffic_rejected", request_id=%audit.id, caller=%audit.caller, alias=%audit.alias,
        scope=limit.scope, kind=limit.kind, attempts=audit.attempts, retry_after=limit.retry_after);
    if audit.attempts > 0 {
        // A previously admitted attempt already failed. Do not label that whole request
        // as a locally rejected request, or encourage a client to replay it as one.
        return reject(
            audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "no_available_upstream",
        );
    }
    let code = limit.code();
    audit.finish(429, code);
    let mut body = error_body(
        audit.protocol,
        StatusCode::TOO_MANY_REQUESTS,
        code,
        "rate_limit_error",
    );
    body["error"]["scope"] = json!(limit.scope);
    let error = Json(body);
    let mut response = tagged(
        (StatusCode::TOO_MANY_REQUESTS, error).into_response(),
        &audit.id,
    );
    if let Some(seconds) = limit.retry_after {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, seconds.into());
    }
    response
}

pub async fn models(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let mut audit = Audit::new();
    let Some(name) = g.auth.identify(&headers) else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    audit.caller = name.to_owned();
    let rows: Vec<_> = g.config.callers[name]
        .models
        .iter()
        .map(|alias| {
            let mut model = json!({"id":alias,"object":"model","created":0,"owned_by":"sluice"});
            let mut profiles = Vec::new();
            for target in &g.config.models[alias] {
                if let Some(profile) = g.config.upstreams[&target.upstream]
                    .models
                    .get(&target.model)
                    && !profiles.contains(&profile)
                {
                    profiles.push(profile);
                }
            }
            if !profiles.is_empty() {
                model["sluice"] = json!({"upstream_profiles":profiles});
            }
            model
        })
        .collect();
    audit.finish(200, "models_list");
    tagged(
        Json(json!({"object":"list","data":rows})).into_response(),
        &audit.id,
    )
}

pub async fn chat(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Chat, None).await
}

pub async fn responses(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Responses, None).await
}

pub async fn responses_count(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::ResponsesCount, None).await
}

pub async fn messages(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Messages, None).await
}

pub async fn messages_count(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::MessagesCount, None).await
}

pub async fn gemini(
    State(g): State<Arc<Gateway>>,
    Path(action): Path<String>,
    req: Request,
) -> Response {
    let Some((alias, operation)) = Operation::parse_model_action(&action) else {
        return reject(
            &mut Audit::new(),
            StatusCode::NOT_FOUND,
            "unknown_model_operation",
        );
    };
    forward(&g, req, operation, Some(alias)).await
}

async fn forward(
    g: &Gateway,
    req: Request,
    operation: Operation,
    path_model: Option<&str>,
) -> Response {
    let mut audit = Audit::new();
    audit.protocol = operation.protocol();
    let deadline = Instant::now() + TOTAL;
    let key_header = match operation.protocol() {
        Protocol::Messages => Some("x-api-key"),
        Protocol::Gemini => Some("x-goog-api-key"),
        _ => None,
    };
    let Some(name) = g.auth.identify_with_header(req.headers(), key_header) else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let anthropic_headers = (key_header == Some("x-api-key")).then(|| {
        (
            req.headers().get("anthropic-version").cloned(),
            req.headers()
                .get_all("anthropic-beta")
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
        )
    });
    audit.caller = name.to_owned();
    let session_id = match session_id(req.headers()) {
        Ok(value) => value.map(str::to_owned),
        Err(()) => return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_session_id"),
    };
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_REQUEST_BYTES)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            return reject(
                &mut audit,
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_request_body",
            );
        }
        Err(_) => return reject(&mut audit, StatusCode::REQUEST_TIMEOUT, "request_timeout"),
    };
    let Ok(mut input) = serde_json::from_slice::<Value>(&body) else {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_json");
    };
    if !input.is_object() {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_json");
    }
    let Some(alias) = path_model.or_else(|| input["model"].as_str()) else {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "model_required");
    };
    if !g.config.callers[name]
        .models
        .iter()
        .any(|allowed| allowed == alias)
    {
        return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
    }
    let alias = alias.to_owned();
    audit.alias = alias.clone();
    let Some(streaming) = operation.streaming(&input) else {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_stream_flag");
    };
    if operation.external_context(&input) {
        return reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "unsupported_managed_context",
        );
    }
    let requirements_body = if operation == Operation::GeminiCount {
        input
            .get("generateContentRequest")
            .or_else(|| input.get("generate_content_request"))
            .unwrap_or(&input)
    } else {
        &input
    };
    let route = RouteRequest {
        config: &g.config,
        alias: &alias,
        caller: name,
        requirements: Requirements::native(operation.protocol(), requirements_body, streaming),
        session: session_id
            .as_deref()
            .map(|id| SessionKey::new(name, &alias, id)),
    };
    let mut tried = HashSet::new();
    while tried.len() < MAX_ATTEMPTS {
        if Instant::now() >= deadline {
            return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "gateway_timeout");
        }
        let decision = g.routing.next(&route, &tried, &mut audit.admission);
        for (index, reason) in decision.excluded {
            let target = &g.config.models[&alias][index];
            tracing::info!(event="route_excluded", request_id=%audit.id, caller=name, alias=%alias,
                upstream=%target.upstream, model=%target.model, attempt=tried.len()+1, reason);
        }
        let candidate = match decision.candidate {
            Ok(candidate) => candidate,
            Err(error) => {
                let (status, code) = match error {
                    NoRoute::Traffic(limit) => return traffic_rejection(&mut audit, limit),
                    NoRoute::Unsupported => {
                        (StatusCode::BAD_REQUEST, "unsupported_model_capabilities")
                    }
                    NoRoute::ContextConflict => {
                        (StatusCode::CONFLICT, "incompatible_session_context")
                    }
                    NoRoute::Unavailable => {
                        (StatusCode::SERVICE_UNAVAILABLE, "no_available_upstream")
                    }
                    NoRoute::SessionCapacity => {
                        (StatusCode::SERVICE_UNAVAILABLE, "session_capacity_reached")
                    }
                };
                return reject(&mut audit, status, code);
            }
        };
        tried.insert((candidate.upstream.clone(), candidate.account.clone()));
        audit.attempts = tried.len();
        audit.upstream.clone_from(&candidate.upstream);
        audit.model.clone_from(&candidate.model);
        audit.account.clone_from(&candidate.account);
        operation.rewrite_request(&mut input, &candidate.model);
        let first_deadline = deadline.min(Instant::now() + FIRST);
        let Some(endpoint) = operation.path(
            &g.config.upstreams[&candidate.upstream].base_url,
            &candidate.model,
        ) else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_upstream_request",
            );
        };
        let mut outbound = g.client.post(endpoint).header(
            header::ACCEPT,
            if streaming {
                "text/event-stream"
            } else {
                "application/json"
            },
        );
        if let Some((version, beta)) = &anthropic_headers {
            let version = version
                .clone()
                .unwrap_or_else(|| header::HeaderValue::from_static("2023-06-01"));
            outbound = outbound.header("anthropic-version", version);
            for value in beta {
                outbound = outbound.header("anthropic-beta", value);
            }
        }
        let request = outbound.json(&input).build();
        let Ok(mut request) = request else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_upstream_request",
            );
        };
        match timeout_at(
            first_deadline,
            candidate.credential.authorize_for(&mut request, key_header),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(crate::credential::AuthFailure::Rejected)) => {
                g.routing.backoff(&candidate, Scope::Account, None);
                audit.attempt("credential_rejected", 401, None);
                continue;
            }
            Ok(Err(crate::credential::AuthFailure::Temporary)) | Err(_) => {
                g.routing
                    .backoff(&candidate, Scope::Account, Some(Duration::from_secs(5)));
                audit.attempt("credential_temporarily_unavailable", 503, Some(5));
                continue;
            }
        }
        if !g.routing.dispatchable(&candidate) {
            audit.attempt("account_changed_before_dispatch", 503, None);
            continue;
        }
        let sent_auth = request.headers().get(header::AUTHORIZATION).cloned();
        let response = match timeout_at(first_deadline, g.client.execute(request)).await {
            Ok(Ok(response)) => response,
            Ok(Err(e)) if e.is_connect() => {
                g.routing
                    .backoff(&candidate, Scope::Upstream, Some(Duration::from_secs(5)));
                audit.attempt("connect_failed", 502, Some(5));
                continue;
            }
            Ok(Err(_)) => {
                return reject(
                    &mut audit,
                    StatusCode::BAD_GATEWAY,
                    "upstream_transport_error",
                );
            }
            Err(_) => return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout"),
        };
        let status = response.status();
        match status {
            StatusCode::UNAUTHORIZED => {
                if candidate
                    .credential
                    .authentication_rejected(sent_auth.as_ref())
                    .await
                {
                    g.routing.backoff(&candidate, Scope::Account, None);
                    audit.attempt("account_unauthorized", 401, None);
                } else {
                    audit.attempt("access_token_rejected", 401, None);
                }
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let duration = retry_after(response.headers());
                let (scope, reason) = if response
                    .headers()
                    .get("x-ratelimit-scope")
                    .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"account"))
                {
                    (Scope::Account, "account_rate_limited")
                } else {
                    (Scope::Upstream, "upstream_rate_limited")
                };
                g.routing.backoff(&candidate, scope, Some(duration));
                audit.attempt(reason, 429, Some(duration.as_secs()));
            }
            StatusCode::OK => {
                candidate
                    .credential
                    .authentication_accepted(sent_auth.as_ref())
                    .await;
                audit.attempt("accepted", 200, None);
                return complete(
                    response,
                    audit,
                    alias,
                    streaming,
                    deadline,
                    first_deadline,
                    operation,
                )
                .await;
            }
            _ => {
                audit.attempt("upstream_rejected", status.as_u16(), None);
                let outward = if matches!(status.as_u16(), 400 | 413 | 422) {
                    status
                } else {
                    StatusCode::BAD_GATEWAY
                };
                return reject(&mut audit, outward, "upstream_request_failed");
            }
        }
    }
    reject(
        &mut audit,
        StatusCode::SERVICE_UNAVAILABLE,
        "no_available_upstream",
    )
}

fn session_id(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut values = headers.get_all("x-sluice-session").iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    let text = first.to_str().map_err(|_| ())?;
    if values.next().is_some()
        || text.is_empty()
        || text.len() > 128
        || !text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
    {
        return Err(());
    }
    Ok(Some(text))
}

pub(crate) fn retry_after(headers: &HeaderMap) -> Duration {
    let Some(text) = headers
        .get(header::RETRY_AFTER)
        .and_then(|h| h.to_str().ok())
    else {
        return Duration::from_secs(30);
    };
    let seconds = text.parse::<u64>().ok().or_else(|| {
        let date = httpdate::parse_http_date(text).ok()?;
        Some(
            date.duration_since(SystemTime::now())
                .unwrap_or_default()
                .as_secs()
                .saturating_add(1),
        )
    });
    Duration::from_secs(seconds.unwrap_or(30).max(1))
}

async fn complete(
    mut response: reqwest::Response,
    mut audit: Audit,
    alias: String,
    streaming: bool,
    deadline: Instant,
    first_deadline: Instant,
    operation: Operation,
) -> Response {
    if streaming {
        let valid = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"));
        if !valid {
            return reject(&mut audit, StatusCode::BAD_GATEWAY, "expected_event_stream");
        }
        let id = audit.id.clone();
        return match stream::relay(response, audit, alias, deadline, first_deadline, operation)
            .await
        {
            Ok(body) => tagged(
                (
                    [
                        (header::CONTENT_TYPE, "text/event-stream"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    body,
                )
                    .into_response(),
                &id,
            ),
            Err((mut audit, status)) => reject(
                &mut audit,
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                "upstream_stream_failed",
            ),
        };
    }
    let mut data = Vec::new();
    loop {
        let until = if data.is_empty() {
            first_deadline
        } else {
            deadline
        };
        match timeout_at(until, response.chunk()).await {
            Ok(Ok(Some(chunk))) if data.len().saturating_add(chunk.len()) <= MAX_RESPONSE_BYTES => {
                if !chunk.is_empty() {
                    audit.first_byte();
                }
                data.extend_from_slice(&chunk);
            }
            Ok(Ok(None)) => break,
            Err(_) => return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout"),
            _ => return reject(&mut audit, StatusCode::BAD_GATEWAY, "invalid_upstream_body"),
        }
    }
    let Ok(mut value) = serde_json::from_slice::<Value>(&data) else {
        return reject(&mut audit, StatusCode::BAD_GATEWAY, "invalid_upstream_json");
    };
    if !operation.valid_reply(&value) {
        return reject(
            &mut audit,
            StatusCode::BAD_GATEWAY,
            "invalid_upstream_completion",
        );
    }
    operation.rewrite_reply(&mut value, &alias);
    if operation == Operation::Chat && value.get("model").is_none() {
        value["model"] = Value::String(alias);
    }
    if let Some(usage) = operation.usage(&value) {
        audit.usage(&usage);
    }
    audit.finish(200, "success");
    tagged(Json(value).into_response(), &audit.id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rate_backoff_accepts_seconds_and_handles_invalid_headers() {
        let mut headers = HeaderMap::new();
        assert_eq!(retry_after(&headers).as_secs(), 30);
        headers.insert(header::RETRY_AFTER, "7".parse().unwrap());
        assert_eq!(retry_after(&headers).as_secs(), 7);
        headers.insert(header::RETRY_AFTER, "invalid".parse().unwrap());
        assert_eq!(retry_after(&headers).as_secs(), 30);
    }
}
