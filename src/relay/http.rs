//! Admin and public HTTP endpoints for relay settings.
use super::{UpdateError, settings::UpdateInput};
use crate::admin_http::{audit, authenticate, error, response};
use crate::gateway::Gateway;
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post},
};
use std::sync::Arc;
use std::time::Duration;

const MAX_BODY: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    super::setup::routes(super::users_http::routes(router))
        .route("/v1/site", get(public_site))
        .route("/admin/v1/settings", get(read).put(update))
        .route("/admin/v1/settings/keyring/rotate", post(rotate))
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

async fn public_site(State(g): State<Arc<Gateway>>) -> Response {
    let id = new_id();
    match g.relay.as_ref() {
        Some(relay) => response(&id, StatusCode::OK, relay.settings().public_view()),
        None => error(&id, StatusCode::NOT_FOUND, "relay_not_configured"),
    }
}

async fn read(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    const ACTION: &str = "site_settings_read";
    let id = new_id();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (Some(relay), Some(store)) = (g.relay.as_ref(), g.usage.as_ref()) else {
        audit(&actor, ACTION, "not_configured", &id);
        return error(&id, StatusCode::NOT_FOUND, "relay_not_configured");
    };
    if !matches!(
        tokio::time::timeout(TIMEOUT, relay.refresh(store)).await,
        Ok(Ok(()))
    ) {
        audit(&actor, ACTION, "unavailable", &id);
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "settings_unavailable");
    }
    audit(&actor, ACTION, "success", &id);
    response(&id, StatusCode::OK, relay.settings().admin_view())
}

async fn update(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    const ACTION: &str = "site_settings_update";
    let id = new_id();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (Some(relay), Some(store)) = (g.relay.as_ref(), g.usage.as_ref()) else {
        audit(&actor, ACTION, "not_configured", &id);
        return error(&id, StatusCode::NOT_FOUND, "relay_not_configured");
    };
    let input = match tokio::time::timeout(TIMEOUT, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(bytes)) => serde_json::from_slice::<UpdateInput>(&bytes).ok(),
        _ => None,
    };
    let Some(input) = input else {
        audit(&actor, ACTION, "invalid_body", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_settings_body");
    };
    match tokio::time::timeout(TIMEOUT, relay.update(store, input, &actor)).await {
        Ok(Ok(_)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, relay.settings().admin_view())
        }
        Ok(Err(UpdateError::Invalid(code))) => {
            audit(&actor, ACTION, "invalid", &id);
            error(&id, StatusCode::BAD_REQUEST, code)
        }
        Ok(Err(UpdateError::Conflict)) => {
            audit(&actor, ACTION, "conflict", &id);
            error(&id, StatusCode::CONFLICT, "settings_revision_conflict")
        }
        _ => {
            audit(&actor, ACTION, "unavailable", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "settings_unavailable")
        }
    }
}

async fn rotate(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    const ACTION: &str = "site_keyring_rotate";
    let id = new_id();
    let (actor, _) = match authenticate(&g, &headers, true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (Some(relay), Some(store)) = (g.relay.as_ref(), g.usage.as_ref()) else {
        audit(&actor, ACTION, "not_configured", &id);
        return error(&id, StatusCode::NOT_FOUND, "relay_not_configured");
    };
    match tokio::time::timeout(TIMEOUT, relay.rotate(store, &actor)).await {
        Ok(Ok(resealed)) => {
            audit(&actor, ACTION, "success", &id);
            response(
                &id,
                StatusCode::OK,
                serde_json::json!({"resealed": resealed, "active_key_id": relay.keyring.active_key_id(), "revision": relay.settings().revision}),
            )
        }
        Ok(Err(UpdateError::Conflict)) => {
            audit(&actor, ACTION, "conflict", &id);
            error(&id, StatusCode::CONFLICT, "settings_revision_conflict")
        }
        _ => {
            audit(&actor, ACTION, "unavailable", &id);
            error(&id, StatusCode::SERVICE_UNAVAILABLE, "settings_unavailable")
        }
    }
}
