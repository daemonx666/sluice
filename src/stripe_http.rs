use crate::{
    admin_http::{audit, authenticate, error, response},
    gateway::Gateway,
    stripe::StripeEvent,
    usage_store::{OrderError, RefundError, Store},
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
struct Amount {
    amount_micros: u64,
}

async fn read_amount(req: Request, deadline: Instant) -> Option<u64> {
    let bytes = timeout_at(deadline, to_bytes(req.into_body(), 4096))
        .await
        .ok()?
        .ok()?;
    serde_json::from_slice::<Amount>(&bytes)
        .ok()
        .map(|value| value.amount_micros)
}

fn public_id(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub(crate) fn clock() -> Result<u64, ()> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .map_err(|_| ())
}

pub(crate) fn idempotency_key(headers: &HeaderMap) -> Option<String> {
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

async fn wallet_store<'a>(
    g: &'a Gateway,
    headers: &HeaderMap,
    id: &str,
) -> Result<(&'a str, &'a Store), Box<Response>> {
    let caller = g
        .auth
        .identify(headers)
        .await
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
    let (caller, store) = match wallet_store(&g, req.headers(), &id).await {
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
    let Some(amount) = read_amount(req, deadline)
        .await
        .filter(|amount| config.topups_micros.contains(amount))
    else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_wallet_topup");
    };
    let Ok(now) = clock() else {
        return order_error(&id, OrderError::Unavailable);
    };
    let order = match timeout_at(deadline, store.start_order(caller, amount, &key, now)).await {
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
    let (caller, store) = match wallet_store(&g, &headers, &id).await {
        Ok(value) => value,
        Err(rejection) => return *rejection,
    };
    if !public_id(&order_id) {
        return order_error(&id, OrderError::NotFound);
    }
    match tokio::time::timeout(TIMEOUT, store.order(caller, &order_id)).await {
        Ok(Ok(value)) => response(&id, StatusCode::OK, json!(value)),
        Ok(Err(failure)) => order_error(&id, failure),
        Err(_) => order_error(&id, OrderError::Unavailable),
    }
}

fn refund_error(id: &str, failure: RefundError) -> Response {
    let (status, code) = match failure {
        RefundError::NotFound => (StatusCode::NOT_FOUND, "wallet_refund_not_found"),
        RefundError::Conflict => (StatusCode::CONFLICT, "wallet_refund_conflict"),
        RefundError::Insufficient => (StatusCode::CONFLICT, "wallet_insufficient"),
        RefundError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "wallet_refund_unavailable"),
    };
    error(id, status, code)
}

pub async fn create_refund(
    State(g): State<Arc<Gateway>>,
    Path(order_id): Path<String>,
    req: Request,
) -> Response {
    const ACTION: &str = "wallet_refund_create";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(value) => value,
        Err(rejection) => return rejection,
    };
    let result = execute_refund(&g, &order_id, &id, req).await;
    audit(
        &actor,
        ACTION,
        if result.status().is_success() {
            "success"
        } else {
            "failed"
        },
        &id,
    );
    result
}

async fn execute_refund(g: &Gateway, order_id: &str, id: &str, req: Request) -> Response {
    let Some((stripe, store)) = g.stripe.as_ref().zip(g.usage.as_ref()) else {
        return error(id, StatusCode::NOT_FOUND, "stripe_not_configured");
    };
    if !public_id(order_id) {
        return refund_error(id, RefundError::NotFound);
    }
    let Some(key) = idempotency_key(req.headers()) else {
        return error(id, StatusCode::BAD_REQUEST, "invalid_idempotency_key");
    };
    let deadline = Instant::now() + TIMEOUT;
    let Some(amount) = read_amount(req, deadline)
        .await
        .filter(|value| *value > 0 && *value <= i64::MAX as u64 && value.is_multiple_of(10_000))
    else {
        return error(id, StatusCode::BAD_REQUEST, "invalid_refund_amount");
    };
    let Ok(now) = clock() else {
        return refund_error(id, RefundError::Unavailable);
    };
    let refund = match timeout_at(deadline, store.start_refund(order_id, amount, &key, now)).await {
        Ok(Ok(value)) => value,
        Ok(Err(failure)) => return refund_error(id, failure),
        Err(_) => return refund_error(id, RefundError::Unavailable),
    };
    if refund.state != "draft" {
        return response(id, StatusCode::OK, json!(refund));
    }
    if now.saturating_sub(refund.created_at) >= DRAFT_RETRY_SECONDS {
        return error(id, StatusCode::CONFLICT, "wallet_refund_retry_expired");
    }
    let result = timeout_at(
        deadline,
        stripe.create_refund(&g.client, &refund.id, &refund.payment_intent, amount, now),
    )
    .await;
    let Ok(Ok(update)) = result else {
        tracing::warn!(event="stripe_refund_unavailable", request_id=%id, refund_id=%refund.id);
        return error(id, StatusCode::BAD_GATEWAY, "stripe_refund_unavailable");
    };
    match timeout_at(deadline, store.record_refund(update)).await {
        Ok(Ok(value)) => response(id, StatusCode::OK, json!(value)),
        Ok(Err(failure)) => refund_error(id, failure),
        Err(_) => refund_error(id, RefundError::Unavailable),
    }
}

pub async fn refund(
    State(g): State<Arc<Gateway>>,
    Path((order_id, refund_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "wallet_refund_view";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(value) => value,
        Err(rejection) => return rejection,
    };
    if !public_id(&order_id) || !public_id(&refund_id) {
        audit(&actor, ACTION, "not_found", &id);
        return refund_error(&id, RefundError::NotFound);
    }
    let Some(store) = &g.usage else {
        audit(&actor, ACTION, "unavailable", &id);
        return refund_error(&id, RefundError::Unavailable);
    };
    let result = match tokio::time::timeout(TIMEOUT, store.refund(&order_id, &refund_id)).await {
        Ok(Ok(value)) => response(&id, StatusCode::OK, json!(value)),
        Ok(Err(failure)) => refund_error(&id, failure),
        Err(_) => refund_error(&id, RefundError::Unavailable),
    };
    audit(
        &actor,
        ACTION,
        if result.status().is_success() {
            "success"
        } else {
            "failed"
        },
        &id,
    );
    result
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
    let event = match stripe.event(&parts.headers, &body, now) {
        Ok(Some(event)) => event,
        Ok(None) => return StatusCode::NO_CONTENT.into_response(),
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_stripe_webhook"),
    };
    let referral = g
        .config
        .usage
        .as_ref()
        .and_then(|usage| usage.referrals.as_ref());
    let failure = match event {
        StripeEvent::Checkout(event) => {
            match timeout_at(deadline, store.record_checkout(event, referral)).await {
                Ok(Ok(()) | Err(OrderError::NotFound)) => None,
                Ok(Err(failure)) => Some(order_error(&id, failure)),
                Err(_) => Some(order_error(&id, OrderError::Unavailable)),
            }
        }
        StripeEvent::Refund(event) => {
            match timeout_at(deadline, store.record_refund(event)).await {
                Ok(Ok(_) | Err(RefundError::NotFound)) => None,
                Ok(Err(failure)) => Some(refund_error(&id, failure)),
                Err(_) => Some(refund_error(&id, RefundError::Unavailable)),
            }
        }
    };
    if let Some(response) = failure {
        tracing::warn!(event="stripe_event_rejected", request_id=%id, status=response.status().as_u16());
        response
    } else {
        StatusCode::NO_CONTENT.into_response()
    }
}
