use crate::{
    admin_http::{error, response},
    gateway::Gateway,
    usage_store::Preferences,
};
use axum::{
    body::to_bytes,
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

const MAX_BODY: usize = 4096;
const BODY_TIMEOUT: Duration = Duration::from_secs(5);

fn output(id: &str, value: &Preferences, persistent: bool) -> Response {
    let mut body = serde_json::to_value(value).expect("preferences serializable");
    body["persistent"] = json!(persistent);
    response(id, StatusCode::OK, body)
}

pub async fn get(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let catalog = g.catalog();
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    if uri.query().is_some() {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_query");
    }
    let Some(allowed) = catalog.config.callers.get(caller) else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let Some(store) = &g.usage else {
        return output(&id, &Preferences::default(), false);
    };
    let mut value = match store.preferences(caller).await {
        Ok(value) => value,
        Err(()) => return error(&id, StatusCode::SERVICE_UNAVAILABLE, "settings_unavailable"),
    };
    if value
        .default_model
        .as_ref()
        .is_some_and(|model| !allowed.models.contains(model))
    {
        value.default_model = None;
    }
    output(&id, &value, true)
}

pub async fn put(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let catalog = g.catalog();
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(req.headers()).await.map(str::to_owned) else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    if req.uri().query().is_some() {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_query");
    }
    let Some(allowed) = catalog.config.callers.get(&caller) else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let body = match tokio::time::timeout(BODY_TIMEOUT, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_body"),
        Err(_) => return error(&id, StatusCode::REQUEST_TIMEOUT, "settings_timeout"),
    };
    let value: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_body"),
    };
    if value.as_object().is_none_or(|object| {
        object.len() != 4
            || !["display_name", "default_model", "streaming", "theme"]
                .iter()
                .all(|key| object.contains_key(*key))
    }) {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_body");
    }
    let preferences: Preferences = match serde_json::from_value(value) {
        Ok(value) => value,
        Err(_) => return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_body"),
    };
    if preferences.validate().is_err()
        || preferences
            .default_model
            .as_ref()
            .is_some_and(|model| !allowed.models.contains(model))
    {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_body");
    }
    let Some(store) = &g.usage else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "settings_unavailable");
    };
    if store.save_preferences(&caller, &preferences).await.is_err() {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "settings_unavailable");
    }
    output(&id, &preferences, true)
}
