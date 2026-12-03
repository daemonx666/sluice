use crate::{
    admin_http::{audit, authenticate, error, response},
    gateway::Gateway,
    usage_store::{ProviderBillError, ProviderBillInput},
};
use axum::{
    Router,
    body::to_bytes,
    extract::{OriginalUri, Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 1024 * 1024;
const MAX_QUERY: usize = 4096;

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route("/admin/v1/provider-bills", get(list).post(import))
        .route("/admin/v1/provider-bills/feeds", get(feeds))
        .route("/admin/v1/provider-bills/{id}", get(detail))
}

fn valid_upstream(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

fn query(raw: Option<&str>) -> Result<(Option<String>, usize), ()> {
    let raw = raw.unwrap_or("");
    if raw.len() > MAX_QUERY {
        return Err(());
    }
    let mut upstream = None;
    let mut limit = None;
    for (key, value) in url::form_urlencoded::parse(raw.as_bytes()) {
        match key.as_ref() {
            "upstream" if upstream.is_none() && valid_upstream(&value) => {
                upstream = Some(value.into_owned())
            }
            "limit" if limit.is_none() => {
                let parsed = value.parse::<usize>().map_err(|_| ())?;
                if !(1..=1000).contains(&parsed) {
                    return Err(());
                }
                limit = Some(parsed);
            }
            _ => return Err(()),
        }
    }
    Ok((upstream, limit.unwrap_or(20)))
}

fn map_error(id: &str, failure: ProviderBillError) -> Response {
    let (status, code) = match failure {
        ProviderBillError::Invalid => (StatusCode::BAD_REQUEST, "invalid_provider_bill"),
        ProviderBillError::Conflict => (StatusCode::CONFLICT, "provider_bill_conflict"),
        ProviderBillError::NotFound => (StatusCode::NOT_FOUND, "provider_bill_not_found"),
        ProviderBillError::Unavailable => {
            (StatusCode::SERVICE_UNAVAILABLE, "provider_bill_unavailable")
        }
    };
    error(id, status, code)
}

async fn import(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    const ACTION: &str = "provider_bill_import";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let Some(store) = &g.usage else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "provider_bill_unavailable",
        );
    };
    let deadline = Instant::now() + TIMEOUT;
    let bytes = match timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            audit(&actor, ACTION, "invalid_body", &id);
            return error(
                &id,
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_provider_bill_body",
            );
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            return error(&id, StatusCode::REQUEST_TIMEOUT, "provider_bill_timeout");
        }
    };
    let input: ProviderBillInput = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => {
            audit(&actor, ACTION, "invalid_body", &id);
            return error(&id, StatusCode::BAD_REQUEST, "invalid_provider_bill_body");
        }
    };
    if !valid_upstream(&input.upstream) {
        audit(&actor, ACTION, "invalid_body", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_provider_bill_body");
    }
    match timeout_at(deadline, store.import_provider_bill(input)).await {
        Ok(Ok(result)) => {
            audit(&actor, ACTION, "success", &id);
            response(
                &id,
                if result.created {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                },
                json!(result),
            )
        }
        Ok(Err(failure)) => {
            audit(&actor, ACTION, "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "provider_bill_unavailable",
            )
        }
    }
}

async fn list(
    State(g): State<Arc<Gateway>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "provider_bill_list";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let (upstream, limit) = match query(uri.query()) {
        Ok(value) => value,
        Err(()) => {
            audit(&actor, ACTION, "invalid_query", &id);
            return error(&id, StatusCode::BAD_REQUEST, "invalid_provider_bill_query");
        }
    };
    let Some(store) = &g.usage else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "provider_bill_unavailable",
        );
    };
    match timeout_at(
        Instant::now() + TIMEOUT,
        store.provider_bills(upstream.as_deref(), limit),
    )
    .await
    {
        Ok(Ok(bills)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!({"data": bills}))
        }
        Ok(Err(failure)) => {
            audit(&actor, ACTION, "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "provider_bill_unavailable",
            )
        }
    }
}

async fn feeds(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    const ACTION: &str = "provider_bill_feeds";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    match g.bill_feeds.snapshot() {
        Ok(feeds) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!({"data": feeds}))
        }
        Err(()) => {
            audit(&actor, ACTION, "unavailable", &id);
            error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "provider_bill_unavailable",
            )
        }
    }
}

async fn detail(
    State(g): State<Arc<Gateway>>,
    Path(bill_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "provider_bill_detail";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(value) => value,
        Err(response) => return response,
    };
    if !uuid::Uuid::parse_str(&bill_id).is_ok_and(|value| value.to_string() == bill_id) {
        audit(&actor, ACTION, "invalid_id", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_provider_bill_id");
    }
    let Some(store) = &g.usage else {
        audit(&actor, ACTION, "unavailable", &id);
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "provider_bill_unavailable",
        );
    };
    match timeout_at(Instant::now() + TIMEOUT, store.provider_bill(&bill_id)).await {
        Ok(Ok(bill)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(bill))
        }
        Ok(Err(failure)) => {
            audit(&actor, ACTION, "failed", &id);
            map_error(&id, failure)
        }
        Err(_) => {
            audit(&actor, ACTION, "timeout", &id);
            error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "provider_bill_unavailable",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn query_is_bounded_and_unique() {
        assert_eq!(
            query(Some("upstream=old&limit=100")),
            Ok((Some("old".into()), 100))
        );
        assert!(query(Some("limit=1001")).is_err());
        assert!(query(Some("limit=1&limit=2")).is_err());
        assert!(query(Some("other=x")).is_err());
    }
}
