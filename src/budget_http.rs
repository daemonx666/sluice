use crate::{gateway::Gateway, usage_store::BudgetError};
use axum::{
    Json,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_BODY: usize = 4096;
const MAX_REFERENCE: usize = 128;

fn tagged(mut response: Response, id: &str) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    if let Ok(value) = id.parse() {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

fn error(id: &str, status: StatusCode, code: &'static str) -> Response {
    let kind = if status.is_client_error() {
        "invalid_request_error"
    } else {
        "gateway_error"
    };
    tagged(
        (
            status,
            Json(json!({"error":{"message":code,"type":kind,"code":code,"param":null}})),
        )
            .into_response(),
        id,
    )
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return None;
    }
    Some(token)
}

fn equal_secret(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    let mut difference = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        difference |= usize::from(a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0));
    }
    difference == 0
}

fn mapped_error(id: &str, err: BudgetError) -> Response {
    match err {
        BudgetError::Conflict => error(id, StatusCode::CONFLICT, "reconciliation_conflict"),
        BudgetError::NotFound => error(id, StatusCode::NOT_FOUND, "reconciliation_not_found"),
        BudgetError::Unavailable
        | BudgetError::Exhausted
        | BudgetError::WalletInsufficient
        | BudgetError::SubscriptionRequired
        | BudgetError::SubscriptionModelDenied
        | BudgetError::SubscriptionQuota => {
            error(id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable")
        }
    }
}

pub async fn snapshot(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    let Some(config) = g.config.usage.as_ref() else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable");
    };
    let (Some(store), Some(pricing)) = (&g.usage, &config.pricing) else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable");
    };
    let Some(policy) = g.budget_policy(caller) else {
        return error(&id, StatusCode::NOT_FOUND, "budget_not_configured");
    };
    let policy = &policy;
    let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable");
    };
    let now = now.as_secs();
    let start = now - now % 86_400;
    let Some(end) = start.checked_add(86_400) else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable");
    };
    let snapshot = match store.budget_snapshot(caller, &pricing.currency, now).await {
        Ok(snapshot) => snapshot,
        Err(err) => return mapped_error(&id, err),
    };
    tagged(
        Json(
            json!({"currency":pricing.currency, "daily_limit_micros":policy.daily_limit_micros,
        "reservation_micros":policy.reservation_micros, "period_start":start,"period_end":end,
        "settled_micros":snapshot.settled_micros,"held_micros":snapshot.held_micros,
        "unsettled_count":snapshot.unsettled_count}),
        )
        .into_response(),
        &id,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReconciliationRequest {
    request_id: String,
    reference: String,
    currency: String,
    amount_micros: u64,
}

fn valid_reference(reference: &str) -> bool {
    !reference.is_empty()
        && reference.len() <= MAX_REFERENCE
        && reference
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'/'))
}

pub async fn reconcile(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(expected) = g.budget_admin.as_deref() else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_admin_key");
    };
    let Some(actual) = bearer(req.headers()) else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_admin_key");
    };
    if !equal_secret(actual, expected) || g.auth.configured_bearer(req.headers()).is_some() {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_admin_key");
    }
    let Some(config) = g.config.usage.as_ref() else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable");
    };
    let (Some(store), Some(_budget), Some(pricing)) = (&g.usage, &config.budget, &config.pricing)
    else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable");
    };
    let Ok(Ok(body)) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        to_bytes(req.into_body(), MAX_BODY),
    )
    .await
    else {
        return error(
            &id,
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_reconciliation_body",
        );
    };
    let Ok(body) = serde_json::from_slice::<ReconciliationRequest>(&body) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_reconciliation_body");
    };
    let Ok(request_id) = uuid::Uuid::parse_str(&body.request_id) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_reconciliation_body");
    };
    if !valid_reference(&body.reference)
        || body.currency != pricing.currency
        || body.amount_micros > i64::MAX as u64
    {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_reconciliation_body");
    }
    let result = match store
        .reconcile(
            &request_id.to_string(),
            &body.reference,
            &body.currency,
            body.amount_micros,
        )
        .await
    {
        Ok(result) => result,
        Err(err) => return mapped_error(&id, err),
    };
    tagged(Json(result).into_response(), &id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_admin_headers_and_references() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            header::HeaderValue::from_static("bEaReR secret"),
        );
        assert_eq!(bearer(&headers), Some("secret"));
        headers.append(
            header::AUTHORIZATION,
            header::HeaderValue::from_static("Bearer other"),
        );
        assert_eq!(bearer(&headers), None);
        assert!(equal_secret("secret", "secret"));
        assert!(!equal_secret("secret", "secrets"));
        assert!(valid_reference("invoice/2026-01"));
        assert!(!valid_reference("bad reference\n"));
        assert!(!valid_reference(&"x".repeat(MAX_REFERENCE + 1)));
    }
}
