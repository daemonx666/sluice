//! First-run setup: creating the first root account.
//!
//! While no root has finished signing up, each node prints a one-time setup
//! token to its log at startup. `/setup` takes that token, a username and an
//! optional email, creates the root user and hands back an invitation; the
//! page then registers a password and a TOTP factor through the normal local
//! sign-up endpoints. Once a root has a password and a second factor the
//! wizard closes for good: the page and the API answer 404.
use super::directory::{SiteRole, new_caller, normalize_email, normalize_username};
use crate::admin_http::{error, page_asset, response};
use crate::auth::{IssuedKeyDigest, secret_digest, unix_seconds};
use crate::gateway::Gateway;
use crate::usage_store::{DirectoryError, IdentityError, NewUser, Store};
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MAX_BODY: usize = 16 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);
const ACTION: &str = "relay_setup_root";

/// The digest of this node's setup token, while setup is open.
#[derive(Default)]
pub(crate) struct SetupToken(Mutex<Option<IssuedKeyDigest>>);

impl SetupToken {
    fn get(&self) -> Option<IssuedKeyDigest> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn set(&self, digest: Option<IssuedKeyDigest>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = digest;
    }
}

impl super::Relay {
    /// Opens setup with a fresh token when no root has finished signing up.
    pub async fn prepare_setup(&self, store: &Store) -> Result<(), String> {
        let done = store
            .relay_setup_done()
            .await
            .map_err(|_| "relay setup state unavailable")?;
        if done {
            self.setup.set(None);
            return Ok(());
        }
        let token = crate::oidc_http::token();
        self.setup.set(Some(secret_digest(&token)));
        tracing::warn!(
            event = "relay_setup_token",
            token = %token,
            path = "/setup",
            "first-run setup is open: create the root account at /setup with this one-time token"
        );
        Ok(())
    }
}

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route("/setup", get(page))
        .route("/setup/setup.js", get(script))
        .route("/v1/setup", post(create_root))
}

/// Setup is served only when relay and local sign-in are configured, this
/// node holds a token and the store says no root has finished signing up.
async fn open(g: &Gateway) -> Result<bool, ()> {
    let (Some(relay), Some(_), Some(store)) = (&g.relay, &g.local_auth, &g.usage) else {
        return Ok(false);
    };
    if relay.setup.get().is_none() {
        return Ok(false);
    }
    match tokio::time::timeout(TIMEOUT, store.relay_setup_done()).await {
        Ok(Ok(true)) => {
            relay.setup.set(None);
            Ok(false)
        }
        Ok(Ok(false)) => Ok(true),
        _ => Err(()),
    }
}

async fn page(State(g): State<Arc<Gateway>>) -> Response {
    match open(&g).await {
        Ok(true) => page_asset(include_str!("setup/index.html"), "text/html; charset=utf-8"),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(()) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn script(State(g): State<Arc<Gateway>>) -> Response {
    if g.relay.is_none() || g.local_auth.is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }
    page_asset(
        include_str!("setup/setup.js"),
        "text/javascript; charset=utf-8",
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetupInput {
    token: String,
    username: String,
    #[serde(default)]
    email: Option<String>,
}

fn audit(result: &'static str, request_id: &str) {
    tracing::info!(
        event = "admin_action",
        actor = "setup",
        action = ACTION,
        result,
        request_id
    );
}

async fn create_root(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (Some(relay), Some(local), Some(store)) = (&g.relay, &g.local_auth, &g.usage) else {
        return error(&id, StatusCode::NOT_FOUND, "setup_closed");
    };
    if !crate::local_auth_http::strict_origin(req.headers(), &local.config.origin) {
        audit("forbidden", &id);
        return error(&id, StatusCode::FORBIDDEN, "invalid_origin");
    }
    let Ok(bytes) = to_bytes(req.into_body(), MAX_BODY).await else {
        return error(&id, StatusCode::PAYLOAD_TOO_LARGE, "request_too_large");
    };
    let Ok(input) = serde_json::from_slice::<SetupInput>(&bytes) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_request");
    };
    match open(&g).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::NOT_FOUND, "setup_closed"),
        Err(()) => return error(&id, StatusCode::SERVICE_UNAVAILABLE, "setup_unavailable"),
    }
    let expected = relay.setup.get();
    // Comparing SHA-256 digests leaks nothing useful about the token itself.
    if input.token.len() > 128 || expected != Some(secret_digest(&input.token)) {
        audit("unauthorized", &id);
        return error(&id, StatusCode::FORBIDDEN, "invalid_setup_token");
    }
    let Some(username) = normalize_username(&input.username) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_username");
    };
    let email = match input.email.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(raw) => match normalize_email(raw) {
            Some(email) => Some(email),
            None => return error(&id, StatusCode::BAD_REQUEST, "invalid_email"),
        },
    };
    let mut created = Err(DirectoryError::Unavailable);
    // A fresh caller ID collides with an existing one with negligible odds;
    // one retry covers it.
    for _ in 0..2 {
        let Some(caller) = new_caller() else {
            break;
        };
        let new = NewUser {
            team_id: relay.config.public_team.clone(),
            caller,
            username: username.clone(),
            email: email.clone(),
            email_verified: false,
            display_name: username.clone(),
            group_id: None,
            site_role: Some(SiteRole::Root),
            inviter_caller: None,
        };
        created = match tokio::time::timeout(TIMEOUT, store.relay_setup_root(new)).await {
            Ok(result) => result,
            Err(_) => Err(DirectoryError::Unavailable),
        };
        if !matches!(created, Err(DirectoryError::Conflict("caller_taken"))) {
            break;
        }
    }
    let user = match created {
        Ok(user) => user,
        Err(DirectoryError::NotFound) => {
            return error(&id, StatusCode::NOT_FOUND, "setup_closed");
        }
        Err(DirectoryError::Conflict(code)) => {
            audit("conflict", &id);
            return error(&id, StatusCode::CONFLICT, code);
        }
        Err(DirectoryError::Invalid(code)) => return error(&id, StatusCode::BAD_REQUEST, code),
        Err(DirectoryError::Forbidden(code)) => return error(&id, StatusCode::FORBIDDEN, code),
        Err(DirectoryError::Unavailable) => {
            return error(&id, StatusCode::SERVICE_UNAVAILABLE, "setup_unavailable");
        }
    };
    let Some(now) = unix_seconds() else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "setup_unavailable");
    };
    let invitation = crate::oidc_http::token();
    let issued = tokio::time::timeout(
        TIMEOUT,
        store.issue_login_invitation(
            &user.team_id,
            &user.member_id,
            secret_digest(&invitation),
            now + crate::oidc_http::INVITATION_SECONDS,
        ),
    )
    .await;
    match issued {
        Ok(Ok(())) => {}
        // The root already set a password: signing in with it resumes the
        // second-factor enrollment, so setup has nothing more to hand out.
        Ok(Err(IdentityError::Conflict)) => {
            audit("conflict", &id);
            return error(&id, StatusCode::CONFLICT, "setup_in_progress");
        }
        _ => return error(&id, StatusCode::SERVICE_UNAVAILABLE, "setup_unavailable"),
    }
    // Not needed for correctness (lookups fall back to the store), only to
    // show the new root in this node's status right away.
    let _ = tokio::time::timeout(TIMEOUT, relay.refresh_directory(store)).await;
    audit("success", &id);
    response(
        &id,
        StatusCode::CREATED,
        json!({"caller": user.caller, "username": user.username, "invitation": invitation}),
    )
}
