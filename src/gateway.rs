use crate::{
    audit::Audit,
    auth::Auth,
    config::Config,
    routing::{Routing, Scope},
    stream,
};
use axum::{
    Json,
    body::to_bytes,
    extract::{Request, State},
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
    config: Config,
    auth: Auth,
    routing: Routing,
    client: reqwest::Client,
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
    let body = Json(json!({"error":{"message":code,"type":kind,"code":code,"param":null}}));
    tagged((status, body).into_response(), &audit.id)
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
        .map(|alias| json!({"id":alias,"object":"model","created":0,"owned_by":"sluice"}))
        .collect();
    audit.finish(200, "models_list");
    tagged(
        Json(json!({"object":"list","data":rows})).into_response(),
        &audit.id,
    )
}

pub async fn chat(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let mut audit = Audit::new();
    let deadline = Instant::now() + TOTAL;
    let Some(name) = g.auth.identify(req.headers()) else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    audit.caller = name.to_owned();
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
    let Some(alias) = input["model"].as_str() else {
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
    let streaming = match input.get("stream") {
        Some(Value::Bool(value)) => *value,
        None | Some(Value::Null) => false,
        _ => return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_stream_flag"),
    };
    let mut tried = HashSet::new();
    while tried.len() < MAX_ATTEMPTS {
        if Instant::now() >= deadline {
            return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "gateway_timeout");
        }
        let Some(candidate) = g.routing.next(&g.config.models[&alias], &tried) else {
            break;
        };
        tried.insert((candidate.upstream.clone(), candidate.account.clone()));
        audit.attempts = tried.len();
        audit.upstream.clone_from(&candidate.upstream);
        audit.model.clone_from(&candidate.model);
        audit.account.clone_from(&candidate.account);
        input["model"] = Value::String(candidate.model.clone());
        let first_deadline = deadline.min(Instant::now() + FIRST);
        let request = g
            .client
            .post(&candidate.endpoint)
            .bearer_auth(&candidate.secret)
            .header(
                header::ACCEPT,
                if streaming {
                    "text/event-stream"
                } else {
                    "application/json"
                },
            )
            .json(&input);
        let response = match timeout_at(first_deadline, request.send()).await {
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
                g.routing.backoff(&candidate, Scope::Account, None);
                audit.attempt("account_unauthorized", 401, None);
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
                audit.attempt("accepted", 200, None);
                return complete(response, audit, alias, streaming, deadline, first_deadline).await;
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

fn retry_after(headers: &HeaderMap) -> Duration {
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
        return match stream::relay(response, audit, alias, deadline, first_deadline).await {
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
    let Ok(Value::Object(mut value)) = serde_json::from_slice(&data) else {
        return reject(&mut audit, StatusCode::BAD_GATEWAY, "invalid_upstream_json");
    };
    if value.contains_key("error") || !value.get("choices").is_some_and(Value::is_array) {
        return reject(
            &mut audit,
            StatusCode::BAD_GATEWAY,
            "invalid_upstream_completion",
        );
    }
    value.insert("model".into(), Value::String(alias));
    if let Some(usage) = value.get("usage") {
        audit.usage(usage);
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
