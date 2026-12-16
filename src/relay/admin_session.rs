//! Admin console sign-in with a relay user account.
//!
//! A relay user with a site role can use the admin API with the same session
//! cookie the portal sets after password + TOTP (or passkey) sign-in. Only
//! local sessions qualify, so every console session has a second factor.
//!
//! The middleware below resolves the cookie once per `/admin/` request and
//! hands the result to the synchronous `admin_http::authenticate` through a
//! task-local value, which no client input can set. Requests that carry an
//! `Authorization` header keep using admin keys and never look at the cookie.
use super::directory::{SiteRole, Status};
use crate::gateway::Gateway;
use axum::{
    extract::{Request, State},
    http::{HeaderMap, header},
    middleware::Next,
    response::Response,
};
use std::sync::Arc;
use std::time::Duration;

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub(crate) struct SessionAdmin {
    /// Audit name: the caller ID, never the username or email.
    pub actor: String,
    pub role: SiteRole,
    /// Signed in within the last five minutes; writes require it.
    pub recent: bool,
    /// The request came from the configured origin; writes require it.
    pub same_origin: bool,
}

tokio::task_local! {
    static ADMIN: Option<SessionAdmin>;
}

/// The session admin of the current request, if the middleware found one.
pub(crate) fn current() -> Option<SessionAdmin> {
    ADMIN.try_with(Clone::clone).ok().flatten()
}

async fn resolve(g: &Gateway, headers: &HeaderMap) -> Option<SessionAdmin> {
    let (Some(relay), Some(local), Some(store)) =
        (g.relay.as_ref(), g.local_auth.as_ref(), g.usage.as_ref())
    else {
        return None;
    };
    let value = crate::oidc_http::cookie(headers, crate::oidc_http::SESSION_COOKIE)?;
    let digest = crate::auth::secret_digest(value);
    let now = crate::auth::unix_seconds()?;
    let same_origin = crate::local_auth_http::strict_origin(headers, &local.config.origin);
    let lookup = async {
        let login = store.lookup_local_session(digest, now).await.ok()??;
        if login.team != relay.config.public_team {
            return None;
        }
        // Read the role from the store, not a node's copy, so a revoked role
        // stops working on every node at once.
        let user = store.relay_user(&login.member).await.ok()??;
        if user.status != Status::Active || user.team_id != login.team {
            return None;
        }
        let role = user.site_role?;
        let recent = store
            .recent_local_session(digest, now)
            .await
            .ok()
            .flatten()
            .is_some_and(|(team, member)| team == login.team && member == login.member);
        Some(SessionAdmin {
            actor: format!("user:{}", user.caller),
            role,
            recent,
            same_origin,
        })
    };
    tokio::time::timeout(LOOKUP_TIMEOUT, lookup)
        .await
        .ok()
        .flatten()
}

pub(crate) async fn middleware(
    State(g): State<Arc<Gateway>>,
    request: Request,
    next: Next,
) -> Response {
    let admin = if request.uri().path().starts_with("/admin/")
        && !request.headers().contains_key(header::AUTHORIZATION)
    {
        let headers = request.headers().clone();
        resolve(&g, &headers).await
    } else {
        None
    };
    ADMIN.scope(admin, next.run(request)).await
}
