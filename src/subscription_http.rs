use crate::{
    admin_http::{error, response},
    gateway::Gateway,
    stripe_http::{clock, idempotency_key},
    usage_store::SubscriptionError,
};
use axum::{
    body::to_bytes,
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_BODY: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(10);

fn allowed_plan(allowed: &[String], aliases: &std::collections::BTreeSet<String>) -> bool {
    aliases.iter().any(|alias| allowed.contains(alias))
}

fn subscription_error(id: &str, failure: SubscriptionError) -> Response {
    match failure {
        SubscriptionError::Conflict => error(id, StatusCode::CONFLICT, "subscription_conflict"),
        SubscriptionError::Insufficient => {
            error(id, StatusCode::PAYMENT_REQUIRED, "wallet_insufficient")
        }
        SubscriptionError::Unavailable => error(
            id,
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription_unavailable",
        ),
    }
}

pub async fn list(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let catalog = g.catalog();
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    if uri.query().is_some() {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_subscription_query");
    }
    let Some(config) = &g.config.usage else {
        return error(&id, StatusCode::NOT_FOUND, "subscriptions_not_found");
    };
    let Some(subscriptions) = &config.subscriptions else {
        return error(&id, StatusCode::NOT_FOUND, "subscriptions_not_found");
    };
    if !subscriptions.required_callers.contains(caller) {
        return error(&id, StatusCode::NOT_FOUND, "subscriptions_not_found");
    }
    let (Some(store), Some(pricing), Some(caller_config)) = (
        &g.usage,
        &config.pricing,
        catalog.config.callers.get(caller),
    ) else {
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription_unavailable",
        );
    };
    let Ok(now) = clock() else {
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription_unavailable",
        );
    };
    let rows = match timeout_at(
        Instant::now() + TIMEOUT,
        store.subscriptions(caller, &pricing.currency, now),
    )
    .await
    {
        Ok(Ok(rows)) => rows,
        Ok(Err(failure)) => return subscription_error(&id, failure),
        Err(_) => {
            return error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "subscription_unavailable",
            );
        }
    };
    let plans: Vec<_> = subscriptions.plans.iter().filter(|(_, plan)| allowed_plan(&caller_config.models, &plan.model_aliases))
        .map(|(plan_id, plan)| json!({"id":plan_id,"price_micros":plan.price_micros,
            "duration_secs":plan.duration_secs,"model_aliases":plan.model_aliases,"max_requests":plan.max_requests})).collect();
    response(
        &id,
        StatusCode::OK,
        json!({"currency":pricing.currency,"plans":plans,"subscriptions":rows}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Purchase {
    plan: String,
}

pub async fn purchase(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let catalog = g.catalog();
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(req.headers()).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    let Some(config) = &g.config.usage else {
        return error(&id, StatusCode::NOT_FOUND, "subscriptions_not_found");
    };
    let Some(subscriptions) = &config.subscriptions else {
        return error(&id, StatusCode::NOT_FOUND, "subscriptions_not_found");
    };
    if !subscriptions.required_callers.contains(caller) {
        return error(&id, StatusCode::NOT_FOUND, "subscriptions_not_found");
    }
    let Some(key) = idempotency_key(req.headers()) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_idempotency_key");
    };
    let (Some(store), Some(pricing), Some(caller_config)) = (
        &g.usage,
        &config.pricing,
        catalog.config.callers.get(caller),
    ) else {
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription_unavailable",
        );
    };
    let deadline = Instant::now() + TIMEOUT;
    let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            return error(
                &id,
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_subscription_body",
            );
        }
        Err(_) => return error(&id, StatusCode::REQUEST_TIMEOUT, "subscription_timeout"),
    };
    let body: Purchase = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_subscription_body"),
    };
    let Some(plan) = subscriptions
        .plans
        .get(&body.plan)
        .filter(|plan| allowed_plan(&caller_config.models, &plan.model_aliases))
    else {
        return error(&id, StatusCode::NOT_FOUND, "subscription_plan_not_found");
    };
    let Ok(now) = clock() else {
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription_unavailable",
        );
    };
    match timeout_at(
        deadline,
        store.purchase_subscription(caller, &pricing.currency, &body.plan, plan, &key, now),
    )
    .await
    {
        Ok(Ok(subscription)) => response(&id, StatusCode::OK, json!(subscription)),
        Ok(Err(failure)) => subscription_error(&id, failure),
        Err(_) => error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription_unavailable",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn plan_must_match_an_authorized_model() {
        let allowed = vec!["first".to_owned()];
        assert!(allowed_plan(
            &allowed,
            &["first".to_owned(), "second".to_owned()]
                .into_iter()
                .collect()
        ));
        assert!(!allowed_plan(
            &allowed,
            &["other".to_owned()].into_iter().collect()
        ));
        assert!(!allowed_plan(&allowed, &Default::default()));
    }
}
