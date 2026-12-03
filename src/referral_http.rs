use crate::{
    admin_http::{error, response},
    gateway::Gateway,
    stripe_http::clock,
    usage_store::{ReferralError, Store},
};
use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(10);

async fn context<'a>(
    g: &'a Gateway,
    headers: &HeaderMap,
    id: &str,
) -> Result<(&'a str, &'a Store, &'a str), Box<Response>> {
    let caller = g
        .auth
        .identify(headers)
        .await
        .ok_or_else(|| Box::new(error(id, StatusCode::UNAUTHORIZED, "invalid_api_key")))?;
    let Some(config) = &g.config.usage else {
        return Err(Box::new(error(
            id,
            StatusCode::NOT_FOUND,
            "referrals_not_found",
        )));
    };
    if config.referrals.is_none()
        || config
            .wallet
            .as_ref()
            .is_none_or(|wallet| !wallet.callers.contains(caller))
    {
        return Err(Box::new(error(
            id,
            StatusCode::NOT_FOUND,
            "referrals_not_found",
        )));
    }
    let (Some(store), Some(pricing)) = (&g.usage, &config.pricing) else {
        return Err(Box::new(error(
            id,
            StatusCode::SERVICE_UNAVAILABLE,
            "referrals_unavailable",
        )));
    };
    Ok((caller, store, &pricing.currency))
}

fn map_error(id: &str, failure: ReferralError) -> Response {
    let (status, code) = match failure {
        ReferralError::Invalid => (StatusCode::BAD_REQUEST, "invalid_referral"),
        ReferralError::Conflict => (StatusCode::CONFLICT, "referral_conflict"),
        ReferralError::NotFound => (StatusCode::NOT_FOUND, "referral_not_found"),
        ReferralError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "referrals_unavailable"),
    };
    error(id, status, code)
}

pub async fn status(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (caller, store, currency) = match context(&g, &headers, &id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    match timeout_at(
        Instant::now() + TIMEOUT,
        store.referral_status(caller, currency),
    )
    .await
    {
        Ok(Ok(status)) => response(&id, StatusCode::OK, json!(status)),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "referrals_unavailable",
        ),
    }
}

pub async fn issue(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (caller, store, currency) = match context(&g, &headers, &id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    match timeout_at(
        Instant::now() + TIMEOUT,
        store.issue_referral_code(caller, currency),
    )
    .await
    {
        Ok(Ok(status)) => response(&id, StatusCode::OK, json!(status)),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "referrals_unavailable",
        ),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bind {
    code: String,
}

pub async fn bind(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (caller, store, currency) = match context(&g, req.headers(), &id).await {
        Ok(value) => value,
        Err(response) => return *response,
    };
    let deadline = Instant::now() + TIMEOUT;
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return error(&id, StatusCode::PAYLOAD_TOO_LARGE, "invalid_referral_body"),
        Err(_) => return error(&id, StatusCode::REQUEST_TIMEOUT, "referral_timeout"),
    };
    let body: Bind = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_referral_body"),
    };
    let Ok(now) = clock() else {
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "referrals_unavailable",
        );
    };
    match timeout_at(
        deadline,
        store.bind_referral(caller, currency, &body.code, now),
    )
    .await
    {
        Ok(Ok(status)) => response(&id, StatusCode::OK, json!(status)),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "referrals_unavailable",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bind_body_rejects_extra_fields() {
        assert!(serde_json::from_str::<Bind>(r#"{"code":"secret","caller":"other"}"#).is_err());
        assert!(serde_json::from_str::<Bind>(r#"{"code":"secret"}"#).is_ok());
    }
}
