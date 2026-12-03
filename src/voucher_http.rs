use crate::{
    admin_http::{audit, authenticate, error, response},
    gateway::Gateway,
    stripe_http::clock,
    usage_store::{Store, VoucherError, VoucherSpec},
};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(10);

fn resources(g: &Gateway) -> Option<(&Store, &str)> {
    let config = g.config.usage.as_ref()?;
    config.wallet.as_ref()?;
    Some((
        g.usage.as_ref()?,
        config.pricing.as_ref()?.currency.as_str(),
    ))
}

fn valid_id(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn map_error(id: &str, failure: VoucherError) -> Response {
    let (status, code) = match failure {
        VoucherError::Invalid => (StatusCode::BAD_REQUEST, "invalid_voucher"),
        VoucherError::Conflict => (StatusCode::CONFLICT, "voucher_conflict"),
        VoucherError::NotFound => (StatusCode::NOT_FOUND, "voucher_not_found"),
        VoucherError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable"),
    };
    error(id, status, code)
}

pub async fn create(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    const ACTION: &str = "voucher_create";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let Some((store, currency)) = resources(&g) else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    let deadline = Instant::now() + TIMEOUT;
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => {
            audit(&actor, ACTION, "invalid_body", &id);
            return error(&id, StatusCode::PAYLOAD_TOO_LARGE, "invalid_voucher_body");
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            return error(&id, StatusCode::REQUEST_TIMEOUT, "voucher_timeout");
        }
    };
    let spec: VoucherSpec = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => {
            audit(&actor, ACTION, "invalid_body", &id);
            return error(&id, StatusCode::BAD_REQUEST, "invalid_voucher_body");
        }
    };
    let Ok(now) = clock() else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    match timeout_at(deadline, store.create_voucher(currency, &spec, now)).await {
        Ok(Ok(voucher)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(voucher))
        }
        Ok(Err(failure)) => {
            audit(&actor, ACTION, "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable")
        }
    }
}

pub async fn view(
    State(g): State<Arc<Gateway>>,
    Path(voucher_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "voucher_view";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    if !valid_id(&voucher_id) {
        audit(&actor, ACTION, "invalid_id", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_voucher_id");
    }
    let Some((store, _)) = resources(&g) else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    match timeout_at(Instant::now() + TIMEOUT, store.voucher(&voucher_id)).await {
        Ok(Ok(voucher)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(voucher))
        }
        Ok(Err(failure)) => {
            audit(&actor, ACTION, "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable")
        }
    }
}

pub async fn revoke(
    State(g): State<Arc<Gateway>>,
    Path(voucher_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "voucher_revoke";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, true, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    if !valid_id(&voucher_id) {
        audit(&actor, ACTION, "invalid_id", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_voucher_id");
    }
    let Some((store, _)) = resources(&g) else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    let Ok(now) = clock() else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    match timeout_at(
        Instant::now() + TIMEOUT,
        store.revoke_voucher(&voucher_id, now),
    )
    .await
    {
        Ok(Ok(voucher)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(voucher))
        }
        Ok(Err(failure)) => {
            audit(&actor, ACTION, "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable")
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Redeem {
    code: String,
}

pub async fn redeem(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(req.headers()).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    if !g
        .config
        .usage
        .as_ref()
        .and_then(|config| config.wallet.as_ref())
        .is_some_and(|wallet| wallet.callers.contains(caller))
    {
        return error(&id, StatusCode::NOT_FOUND, "wallet_not_found");
    }
    let Some((store, currency)) = resources(&g) else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    let deadline = Instant::now() + TIMEOUT;
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return error(&id, StatusCode::PAYLOAD_TOO_LARGE, "invalid_voucher_body"),
        Err(_) => return error(&id, StatusCode::REQUEST_TIMEOUT, "voucher_timeout"),
    };
    let body: Redeem = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_voucher_body"),
    };
    let Ok(now) = clock() else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable");
    };
    match timeout_at(
        deadline,
        store.redeem_voucher(caller, currency, &body.code, now),
    )
    .await
    {
        Ok(Ok(redemption)) => response(&id, StatusCode::OK, json!(redemption)),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(&id, StatusCode::SERVICE_UNAVAILABLE, "voucher_unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resource_ids_and_body_are_strict() {
        assert!(valid_id("4e36eec1-51da-4161-ac98-f99b6a267925"));
        assert!(!valid_id("../bad"));
        assert!(serde_json::from_str::<Redeem>(r#"{"code":"secret","caller":"other"}"#).is_err());
    }
}
