use super::{FIRST, Gateway, forward, reject, resource_result};
use crate::{audit::Audit, capabilities::Protocol, gemini_cache, protocol::Operation};
use axum::{
    extract::{OriginalUri, Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::time::timeout;

pub async fn create(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::GeminiCacheCreate, None).await
}

pub async fn get_cache(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(
        &g,
        req,
        Operation::GeminiCacheGet,
        Some(&format!("cachedContents/{id}")),
    )
    .await
}

pub async fn update(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(
        &g,
        req,
        Operation::GeminiCacheUpdate,
        Some(&format!("cachedContents/{id}")),
    )
    .await
}

pub async fn delete(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(
        &g,
        req,
        Operation::GeminiCacheDelete,
        Some(&format!("cachedContents/{id}")),
    )
    .await
}

pub async fn list(
    State(g): State<Arc<Gateway>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Response {
    let catalog = g.catalog();
    let mut audit = Audit::with_headers(&headers);
    audit.route_revision.clone_from(&catalog.revision);
    audit.protocol = Protocol::Gemini;
    let Some(caller) = g
        .auth
        .identify_with_header(&headers, Some("x-goog-api-key"))
        .await
    else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    audit.caller = caller.to_owned();
    let Some(store) = &g.gemini_cache else {
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "cache_store_unavailable",
        );
    };
    let Ok((limit, after)) = gemini_cache::page_query(uri.query()) else {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_cache_query");
    };
    let Ok(Ok(mut rows)) = timeout(FIRST, store.list_resources(caller, after, limit + 1)).await
    else {
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "cache_store_unavailable",
        );
    };
    let has_next = rows.len() > limit;
    rows.truncate(limit);
    let next = has_next.then(|| rows.last().expect("nonempty page").0.public_id.clone());
    let visible: Vec<Value> = rows
        .into_iter()
        .filter(|(binding, _)| {
            catalog.config.callers[caller]
                .models
                .contains(&binding.alias)
        })
        .map(|(_, metadata)| metadata)
        .collect();
    let mut body = json!({"cachedContents":visible});
    if let Some(next) = next {
        body["nextPageToken"] = next.into();
    }
    resource_result(audit, StatusCode::OK, body, "cache_list")
}
