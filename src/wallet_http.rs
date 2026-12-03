use crate::{
    admin_http::{audit, authenticate, error, response},
    gateway::Gateway,
    usage_store::WalletError,
};
use axum::{
    body::to_bytes,
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 4096;
const MAX_REFERENCE: usize = 128;
const TIMEOUT: Duration = Duration::from_secs(10);

fn valid_caller(caller: &str) -> bool {
    !caller.is_empty()
        && caller.len() <= 256
        && caller.trim() == caller
        && !caller.chars().any(char::is_control)
}

fn valid_reference(reference: &str) -> bool {
    !reference.is_empty()
        && reference.len() <= MAX_REFERENCE
        && reference
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'/'))
}

fn admin_caller(query: Option<&str>) -> Option<String> {
    let mut caller = None;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        if key != "caller" || caller.is_some() || !valid_caller(&value) {
            return None;
        }
        caller = Some(value.into_owned());
    }
    caller
}

fn map_error(id: &str, failure: WalletError) -> Response {
    match failure {
        WalletError::Insufficient => error(id, StatusCode::CONFLICT, "wallet_insufficient"),
        WalletError::Conflict => error(id, StatusCode::CONFLICT, "wallet_conflict"),
        WalletError::Unavailable => {
            error(id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable")
        }
    }
}

pub async fn wallet(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    if uri.query().is_some() {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_wallet_query");
    }
    let Some(config) = &g.config.usage else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    let Some(wallet) = &config.wallet else {
        return error(&id, StatusCode::NOT_FOUND, "wallet_not_found");
    };
    if !wallet.callers.contains(caller) {
        return error(&id, StatusCode::NOT_FOUND, "wallet_not_found");
    }
    let (Some(store), Some(pricing)) = (&g.usage, &config.pricing) else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    let deadline = Instant::now() + TIMEOUT;
    match timeout_at(deadline, store.wallet(caller, &pricing.currency)).await {
        Ok(Ok(snapshot)) => {
            let mut body = json!(snapshot);
            if let Some(amount) = wallet.daily_checkin_micros {
                body["daily_checkin_micros"] = json!(amount);
            }
            response(&id, StatusCode::OK, body)
        }
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable"),
    }
}

pub async fn check_in(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let Some(config) = &g.config.usage else {
        return error(&id, StatusCode::NOT_FOUND, "wallet_checkin_disabled");
    };
    let Some(amount) = config
        .wallet
        .as_ref()
        .filter(|wallet| wallet.callers.contains(caller))
        .and_then(|wallet| wallet.daily_checkin_micros)
    else {
        return error(&id, StatusCode::NOT_FOUND, "wallet_checkin_disabled");
    };
    let (Some(store), Some(pricing), Some(now)) =
        (&g.usage, &config.pricing, crate::auth::unix_seconds())
    else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    match timeout_at(
        Instant::now() + TIMEOUT,
        store.daily_checkin(caller, &pricing.currency, amount, now),
    )
    .await
    {
        Ok(Ok(entry)) => response(&id, StatusCode::OK, json!(entry)),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable"),
    }
}

pub async fn admin_wallet(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, "wallet_view") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let Some(caller) = admin_caller(uri.query()) else {
        audit(&actor, "wallet_view", "invalid_query", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_wallet_query");
    };
    let Some(config) = &g.config.usage else {
        audit(&actor, "wallet_view", "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    if config
        .wallet
        .as_ref()
        .is_none_or(|wallet| !wallet.callers.contains(&caller))
    {
        audit(&actor, "wallet_view", "not_found", &id);
        return error(&id, StatusCode::NOT_FOUND, "wallet_not_found");
    }
    let (Some(store), Some(pricing)) = (&g.usage, &config.pricing) else {
        audit(&actor, "wallet_view", "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    match timeout_at(
        Instant::now() + TIMEOUT,
        store.wallet(&caller, &pricing.currency),
    )
    .await
    {
        Ok(Ok(snapshot)) => {
            audit(&actor, "wallet_view", "success", &id);
            response(&id, StatusCode::OK, json!(snapshot))
        }
        Ok(Err(failure)) => {
            audit(&actor, "wallet_view", "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, "wallet_view", "unavailable", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable")
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Adjustment {
    caller: String,
    reference: String,
    delta_micros: i64,
}

pub async fn adjustment(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, "wallet_adjust") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let deadline = Instant::now() + TIMEOUT;
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            audit(&actor, "wallet_adjust", "invalid_body", &id);
            return error(&id, StatusCode::PAYLOAD_TOO_LARGE, "invalid_wallet_body");
        }
        Err(_) => {
            audit(&actor, "wallet_adjust", "timeout", &id);
            return error(&id, StatusCode::REQUEST_TIMEOUT, "wallet_timeout");
        }
    };
    let body: Adjustment = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(_) => {
            audit(&actor, "wallet_adjust", "invalid_body", &id);
            return error(&id, StatusCode::BAD_REQUEST, "invalid_wallet_body");
        }
    };
    if !valid_caller(&body.caller)
        || !valid_reference(&body.reference)
        || body.delta_micros == 0
        || body.delta_micros == i64::MIN
    {
        audit(&actor, "wallet_adjust", "invalid_body", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_wallet_body");
    }
    let Some(config) = &g.config.usage else {
        audit(&actor, "wallet_adjust", "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    if config
        .wallet
        .as_ref()
        .is_none_or(|wallet| !wallet.callers.contains(&body.caller))
    {
        audit(&actor, "wallet_adjust", "not_found", &id);
        return error(&id, StatusCode::NOT_FOUND, "wallet_not_found");
    }
    let (Some(store), Some(pricing)) = (&g.usage, &config.pricing) else {
        audit(&actor, "wallet_adjust", "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        audit(&actor, "wallet_adjust", "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable");
    };
    match timeout_at(
        deadline,
        store.adjust_wallet(
            &body.caller,
            &pricing.currency,
            &body.reference,
            body.delta_micros,
            now.as_secs(),
        ),
    )
    .await
    {
        Ok(Ok(entry)) => {
            audit(&actor, "wallet_adjust", "success", &id);
            response(&id, StatusCode::OK, json!(entry))
        }
        Ok(Err(failure)) => {
            audit(&actor, "wallet_adjust", "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, "wallet_adjust", "timeout", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "wallet_unavailable")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_scope_and_reference() {
        assert_eq!(admin_caller(Some("caller=team")), Some("team".into()));
        assert_eq!(admin_caller(Some("caller=team&caller=other")), None);
        assert_eq!(admin_caller(Some("caller=team&limit=1")), None);
        assert!(valid_reference("invoice/2026-01"));
        assert!(!valid_reference("bad reference\n"));
        assert!(!valid_reference(&"x".repeat(MAX_REFERENCE + 1)));
    }
}
