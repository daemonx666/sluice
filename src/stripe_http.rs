use crate::{
    admin_http::{error, response},
    gateway::Gateway,
    usage_store::{OrderError, Store},
};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, timeout_at};

const TIMEOUT: Duration = Duration::from_secs(20);
const DRAFT_RETRY_SECONDS: u64 = 23 * 60 * 60;
const MAX_WEBHOOK: usize = 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateOrder {
    amount_micros: u64,
}

fn clock() -> Result<u64, ()> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .map_err(|_| ())
}

fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all("idempotency-key").iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some()
        || value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
    {
        return None;
    }
    Some(value.to_owned())
}

fn wallet_store<'a>(
    g: &'a Gateway,
    headers: &HeaderMap,
    id: &str,
) -> Result<(&'a str, &'a Store), Box<Response>> {
    let caller = g
        .auth
        .identify(headers)
        .ok_or_else(|| Box::new(error(id, StatusCode::UNAUTHORIZED, "invalid_api_key")))?;
    if !g
        .config
        .usage
        .as_ref()
        .and_then(|usage| usage.wallet.as_ref())
        .is_some_and(|wallet| wallet.callers.contains(caller))
    {
        return Err(Box::new(error(
            id,
            StatusCode::NOT_FOUND,
            "wallet_not_found",
        )));
    }
    let store = g.usage.as_ref().ok_or_else(|| {
        Box::new(error(
            id,
            StatusCode::SERVICE_UNAVAILABLE,
            "wallet_unavailable",
        ))
    })?;
    Ok((caller, store))
}

fn order_error(id: &str, failure: OrderError) -> Response {
    let (status, code) = match failure {
        OrderError::Conflict => (StatusCode::CONFLICT, "wallet_order_conflict"),
        OrderError::NotFound => (StatusCode::NOT_FOUND, "wallet_order_not_found"),
        OrderError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "wallet_order_unavailable"),
    };
    error(id, status, code)
}

pub async fn create(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (caller, store) = match wallet_store(&g, req.headers(), &id) {
        Ok(value) => value,
        Err(rejection) => return *rejection,
    };
    let Some((stripe, config)) = g.stripe.as_ref().zip(g.config.stripe.as_ref()) else {
        return error(&id, StatusCode::NOT_FOUND, "stripe_not_configured");
    };
    let Some(key) = idempotency_key(req.headers()) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_idempotency_key");
    };
    let deadline = Instant::now() + TIMEOUT;
    let body = match timeout_at(deadline, to_bytes(req.into_body(), 4096)).await {
        Ok(Ok(bytes)) => serde_json::from_slice::<CreateOrder>(&bytes).ok(),
        _ => None,
    };
    let Some(body) = body.filter(|body| config.topups_micros.contains(&body.amount_micros)) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_wallet_topup");
    };
    let Ok(now) = clock() else {
        return order_error(&id, OrderError::Unavailable);
    };
    let order = match timeout_at(
        deadline,
        store.start_order(caller, body.amount_micros, &key, now),
    )
    .await
    {
        Ok(Ok(value)) => value,
        Ok(Err(failure)) => return order_error(&id, failure),
        Err(_) => return order_error(&id, OrderError::Unavailable),
    };
    if order.state != "draft" {
        return response(&id, StatusCode::OK, json!(order));
    }
    if now.saturating_sub(order.created_at) >= DRAFT_RETRY_SECONDS {
        return error(&id, StatusCode::CONFLICT, "wallet_order_retry_expired");
    }
    let checkout = match timeout_at(
        deadline,
        stripe.create_checkout(&g.client, &order.id, order.amount_micros),
    )
    .await
    {
        Ok(Ok(value)) => value,
        _ => {
            tracing::warn!(event="stripe_checkout_unavailable", request_id=%id, order_id=%order.id);
            return error(&id, StatusCode::BAD_GATEWAY, "stripe_checkout_unavailable");
        }
    };
    match timeout_at(
        deadline,
        store.attach_checkout(caller, &order.id, &checkout.session_id, &checkout.url),
    )
    .await
    {
        Ok(Ok(value)) => response(&id, StatusCode::OK, json!(value)),
        Ok(Err(failure)) => order_error(&id, failure),
        Err(_) => order_error(&id, OrderError::Unavailable),
    }
}

pub async fn order(
    State(g): State<Arc<Gateway>>,
    Path(order_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (caller, store) = match wallet_store(&g, &headers, &id) {
        Ok(value) => value,
        Err(rejection) => return *rejection,
    };
    if !uuid::Uuid::parse_str(&order_id).is_ok_and(|value| value.to_string() == order_id) {
        return order_error(&id, OrderError::NotFound);
    }
    match tokio::time::timeout(TIMEOUT, store.order(caller, &order_id)).await {
        Ok(Ok(value)) => response(&id, StatusCode::OK, json!(value)),
        Ok(Err(failure)) => order_error(&id, failure),
        Err(_) => order_error(&id, OrderError::Unavailable),
    }
}

pub async fn webhook(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some((stripe, store)) = g.stripe.as_ref().zip(g.usage.as_ref()) else {
        return error(&id, StatusCode::NOT_FOUND, "stripe_not_configured");
    };
    let deadline = Instant::now() + TIMEOUT;
    let (parts, body) = req.into_parts();
    let body = match timeout_at(deadline, to_bytes(body, MAX_WEBHOOK)).await {
        Ok(Ok(body)) => body,
        _ => return error(&id, StatusCode::BAD_REQUEST, "invalid_stripe_webhook"),
    };
    let Ok(now) = clock() else {
        return order_error(&id, OrderError::Unavailable);
    };
    let event = match stripe.checkout_event(&parts.headers, &body, now) {
        Ok(Some(event)) => event,
        Ok(None) => return StatusCode::NO_CONTENT.into_response(),
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_stripe_webhook"),
    };
    match timeout_at(deadline, store.record_checkout(event)).await {
        Ok(Ok(()) | Err(OrderError::NotFound)) => StatusCode::NO_CONTENT.into_response(),
        Ok(Err(failure)) => {
            tracing::warn!(event="stripe_checkout_event_rejected", request_id=%id);
            order_error(&id, failure)
        }
        Err(_) => order_error(&id, OrderError::Unavailable),
    }
}
