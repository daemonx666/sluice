use crate::{
    admin_http::{audit, authenticate, error, response},
    auth::{secret_digest as digest, unix_seconds as now},
    gateway::Gateway,
    usage_store::{IdentityError, KeyOwner, LoginSession, Store, VerifiedLogin, valid_identity_id},
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::time::timeout;

const STATE_COOKIE: &str = "sluice_oidc_state";
pub(crate) const SESSION_COOKIE: &str = "sluice_session";
const STATE_SECONDS: u64 = 600;
const SESSION_SECONDS: u64 = 28_800;
pub(crate) const INVITATION_SECONDS: u64 = 86_400;
const MAX_PENDING: usize = 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(10);

struct Pending {
    team: String,
    invitation: Option<[u8; 32]>,
    browser: [u8; 32],
    nonce: String,
    verifier: String,
    expires: Instant,
    expected_member: Option<String>,
    expected_session: Option<[u8; 32]>,
}

#[derive(Default)]
pub(crate) struct LoginAttempts(Mutex<HashMap<String, Pending>>);

impl LoginAttempts {
    fn insert(&self, state: String, pending: Pending) -> Result<(), ()> {
        let mut entries = self.0.lock().map_err(|_| ())?;
        let now = Instant::now();
        entries.retain(|_, attempt| attempt.expires > now);
        if entries.len() >= MAX_PENDING || entries.contains_key(&state) {
            return Err(());
        }
        entries.insert(state, pending);
        Ok(())
    }

    fn take(&self, state: &str, browser: [u8; 32]) -> Option<Pending> {
        let mut entries = self.0.lock().ok()?;
        let attempt = entries.get(state)?;
        if attempt.expires <= Instant::now() || !bool::from(attempt.browser.ct_eq(&browser)) {
            return None;
        }
        entries.remove(state)
    }
}

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}/invitation",
            post(issue_invitation),
        )
        .route("/v1/auth/oidc/start", post(start))
        .route("/v1/auth/oidc/callback", get(callback))
        .route("/v1/auth/session", get(session))
        .route("/v1/auth/logout", post(logout))
}

pub(crate) fn token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

pub(crate) fn valid_token(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut selected = None;
    for value in headers.get_all(header::COOKIE) {
        for field in value.to_str().ok()?.split(';') {
            let Some((key, candidate)) = field.trim().split_once('=') else {
                continue;
            };
            if key == name {
                if selected.is_some() || !valid_token(candidate) {
                    return None;
                }
                selected = Some(candidate);
            }
        }
    }
    selected
}

pub(crate) fn set_cookie(
    out: &mut Response,
    name: &str,
    value: &str,
    path: &str,
    max_age: u64,
    secure: bool,
) {
    let secure = if secure { "; Secure" } else { "" };
    let cookie =
        format!("{name}={value}; Path={path}; Max-Age={max_age}; HttpOnly; SameSite=Lax{secure}");
    out.headers_mut().append(
        header::SET_COOKIE,
        HeaderValue::from_str(&cookie).expect("server-generated cookie"),
    );
}

fn same_origin(headers: &HeaderMap, redirect_uri: &str) -> bool {
    let mut values = headers.get_all(header::ORIGIN).iter();
    let Some(origin) = values.next() else {
        return true;
    };
    values.next().is_none()
        && reqwest::Url::parse(redirect_uri)
            .ok()
            .is_some_and(|url| origin.as_bytes() == url.origin().ascii_serialization().as_bytes())
}

fn unavailable(id: &str) -> Response {
    error(
        id,
        StatusCode::SERVICE_UNAVAILABLE,
        "identity_login_unavailable",
    )
}

fn disabled(id: &str) -> Response {
    error(id, StatusCode::NOT_FOUND, "identity_login_disabled")
}

fn login_denied(id: &str) -> Response {
    error(id, StatusCode::UNAUTHORIZED, "identity_login_denied")
}

async fn issue_invitation(
    State(g): State<Arc<Gateway>>,
    Path((team, member)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "identity_invitation_issue";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, true, &id, ACTION) {
        Ok(value) => value,
        Err(err) => return err,
    };
    if let Err((status, code)) = g.relay_member_guard(&team, &member).await {
        audit(&actor, ACTION, "forbidden", &id);
        return error(&id, status, code);
    }
    let result = if let (true, Some(store), Some(now)) =
        (g.oidc.is_some() || g.local_auth.is_some(), &g.usage, now())
    {
        let invitation = token();
        let expires_at = now + INVITATION_SECONDS;
        match timeout(
            IO_TIMEOUT,
            store.issue_login_invitation(&team, &member, digest(&invitation), expires_at),
        )
        .await
        {
            Ok(Ok(())) => response(
                &id,
                StatusCode::CREATED,
                json!({"invitation":invitation,"expires_at":expires_at}),
            ),
            Ok(Err(IdentityError::Invalid)) => {
                error(&id, StatusCode::BAD_REQUEST, "invalid_identity")
            }
            Ok(Err(IdentityError::NotFound)) => {
                error(&id, StatusCode::NOT_FOUND, "identity_not_found")
            }
            Ok(Err(IdentityError::Conflict)) => {
                error(&id, StatusCode::CONFLICT, "identity_conflict")
            }
            _ => unavailable(&id),
        }
    } else {
        disabled(&id)
    };
    audit(
        &actor,
        ACTION,
        if result.status().is_success() {
            "success"
        } else {
            "failed"
        },
        &id,
    );
    result
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Start {
    team: String,
    invitation: Option<String>,
    #[serde(default)]
    reauthenticate: bool,
}

async fn start(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let headers = req.headers().clone();
    let Some(oidc) = &g.oidc else {
        return disabled(&id);
    };
    let local_origin = g.local_auth.as_ref().is_some_and(|local| {
        crate::local_auth_http::strict_origin(req.headers(), &local.config.origin)
    });
    if !local_origin && !same_origin(req.headers(), oidc.redirect_uri()) {
        return error(&id, StatusCode::FORBIDDEN, "invalid_login_origin");
    }
    if !req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
    {
        return error(&id, StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected_json");
    }
    let Ok(Ok(bytes)) = timeout(IO_TIMEOUT, to_bytes(req.into_body(), 4096)).await else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_login_request");
    };
    let Ok(start) = serde_json::from_slice::<Start>(&bytes) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_login_request");
    };
    if !valid_identity_id(&start.team)
        || start.invitation.as_deref().is_some_and(|v| !valid_token(v))
    {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_login_request");
    }
    let (expected_member, expected_session) = if start.reauthenticate {
        if start.invitation.is_some() {
            return login_denied(&id);
        }
        let session = match member_session(&g, &headers, &id, true).await {
            Ok(session) => session,
            Err(out) => return *out,
        };
        // Re-authentication proves a fresh IdP sign-in for an OIDC session only.
        if session.local || session.login.team != start.team {
            return login_denied(&id);
        }
        (Some(session.login.member), Some(session.digest))
    } else {
        (None, None)
    };
    let Ok(Ok(challenge)) = timeout(IO_TIMEOUT, oidc.begin(&g, start.reauthenticate)).await else {
        return unavailable(&id);
    };
    let browser = token();
    let pending = Pending {
        team: start.team,
        invitation: start.invitation.as_deref().map(digest),
        browser: digest(&browser),
        nonce: challenge.nonce,
        verifier: challenge.verifier,
        expires: Instant::now() + Duration::from_secs(STATE_SECONDS),
        expected_member,
        expected_session,
    };
    if g.login_attempts.insert(challenge.state, pending).is_err() {
        return unavailable(&id);
    }
    let mut out = response(
        &id,
        StatusCode::OK,
        json!({"authorization_url":challenge.url}),
    );
    set_cookie(
        &mut out,
        STATE_COOKIE,
        &browser,
        "/v1/auth/oidc",
        STATE_SECONDS,
        oidc.redirect_uri().starts_with("https://"),
    );
    out
}

#[derive(Deserialize)]
struct Callback {
    code: String,
    state: String,
}

async fn callback(
    State(g): State<Arc<Gateway>>,
    Query(callback): Query<Callback>,
    headers: HeaderMap,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (Some(oidc), Some(store)) = (&g.oidc, &g.usage) else {
        return disabled(&id);
    };
    if callback.code.is_empty() || callback.code.len() > 8192 || callback.state.len() > 512 {
        return login_denied(&id);
    }
    let Some(browser) = cookie(&headers, STATE_COOKIE) else {
        return login_denied(&id);
    };
    let Some(attempt) = g.login_attempts.take(&callback.state, digest(browser)) else {
        return login_denied(&id);
    };
    let (subject, auth_time) = match timeout(
        IO_TIMEOUT,
        oidc.verify(
            &g,
            callback.code,
            attempt.nonce,
            attempt.verifier,
            attempt.expected_member.is_some(),
        ),
    )
    .await
    {
        Ok(Ok(subject)) => subject,
        Ok(Err(crate::oidc::OidcError::Invalid)) => return login_denied(&id),
        Ok(Err(crate::oidc::OidcError::Unavailable)) | Err(_) => return unavailable(&id),
    };
    let Some(now) = now() else {
        return unavailable(&id);
    };
    let session = token();
    let verified = VerifiedLogin {
        team: attempt.team,
        issuer: oidc.issuer().to_owned(),
        subject,
        invitation: attempt.invitation,
        session: digest(&session),
        now,
        expires_at: now + SESSION_SECONDS,
        assurance: oidc.assurance(),
        // Only an explicit max_age=0 round trip proves a recent sign-in; a
        // normal login's auth_time may reflect an older IdP session.
        auth_time: attempt.expected_member.as_ref().and(auth_time),
        expected_member: attempt.expected_member,
        expected_session: attempt.expected_session,
    };
    match timeout(IO_TIMEOUT, store.complete_verified_login(verified)).await {
        Ok(Ok(_)) => {}
        Ok(Err(IdentityError::Unavailable)) | Err(_) => return unavailable(&id),
        Ok(Err(_)) => return login_denied(&id),
    }
    let mut out = empty(&id, StatusCode::SEE_OTHER);
    out.headers_mut()
        .insert(header::LOCATION, HeaderValue::from_static("/portal"));
    let secure = oidc.redirect_uri().starts_with("https://");
    set_cookie(
        &mut out,
        SESSION_COOKIE,
        &session,
        "/",
        SESSION_SECONDS,
        secure,
    );
    set_cookie(&mut out, STATE_COOKIE, "", "/v1/auth/oidc", 0, secure);
    out
}

pub(crate) struct MemberSession<'a> {
    pub store: &'a Store,
    pub login: LoginSession,
    pub digest: [u8; 32],
    pub now: u64,
    /// True for sessions created by local sign-in rather than the OIDC callback.
    pub local: bool,
}

impl MemberSession<'_> {
    pub fn key_owner(&self) -> KeyOwner {
        KeyOwner {
            team: self.login.team.clone(),
            member: self.login.member.clone(),
            session: self.digest,
            now: self.now,
        }
    }
}

pub(crate) async fn member_session<'a>(
    g: &'a Gateway,
    headers: &HeaderMap,
    id: &str,
    write: bool,
) -> Result<MemberSession<'a>, Box<Response>> {
    if g.oidc.is_none() && g.local_auth.is_none() {
        return Err(Box::new(disabled(id)));
    }
    let Some(store) = &g.usage else {
        return Err(Box::new(disabled(id)));
    };
    let value = cookie(headers, SESSION_COOKIE).ok_or_else(|| Box::new(login_denied(id)))?;
    let digest = digest(value);
    let now = now().ok_or_else(|| Box::new(unavailable(id)))?;
    if let Some(local) = &g.local_auth {
        match timeout(IO_TIMEOUT, store.lookup_local_session(digest, now)).await {
            Ok(Ok(Some(login))) => {
                if write && !crate::local_auth_http::strict_origin(headers, &local.config.origin) {
                    return Err(Box::new(error(
                        id,
                        StatusCode::FORBIDDEN,
                        "invalid_login_origin",
                    )));
                }
                return Ok(MemberSession {
                    store,
                    login,
                    digest,
                    now,
                    local: true,
                });
            }
            Ok(Ok(None)) => {}
            _ => return Err(Box::new(unavailable(id))),
        }
    }
    if let Some(oidc) = &g.oidc {
        // Both configured origins belong to this gateway; development OIDC needs
        // an IP loopback callback while WebAuthn needs a localhost origin.
        let local_origin = g.local_auth.as_ref().is_some_and(|local| {
            crate::local_auth_http::strict_origin(headers, &local.config.origin)
        });
        if write && !local_origin && !same_origin(headers, oidc.redirect_uri()) {
            return Err(Box::new(error(
                id,
                StatusCode::FORBIDDEN,
                "invalid_login_origin",
            )));
        }
        return match timeout(
            IO_TIMEOUT,
            store.lookup_login_session(digest, now, oidc.assurance()),
        )
        .await
        {
            Ok(Ok(Some(login))) => Ok(MemberSession {
                store,
                login,
                digest,
                now,
                local: false,
            }),
            Ok(Ok(None)) => Err(Box::new(login_denied(id))),
            _ => Err(Box::new(unavailable(id))),
        };
    }
    Err(Box::new(login_denied(id)))
}

async fn session(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    match member_session(&g, &headers, &id, false).await {
        Ok(session) => response(&id, StatusCode::OK, json!(session.login)),
        Err(err) => *err,
    }
}

async fn logout(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(store) = &g.usage else {
        return disabled(&id);
    };
    if g.oidc.is_none() && g.local_auth.is_none() {
        return disabled(&id);
    }
    let value = cookie(&headers, SESSION_COOKIE);
    let local_session = if let (Some(_), Some(value), Some(now)) = (&g.local_auth, value, now()) {
        match timeout(IO_TIMEOUT, store.lookup_local_session(digest(value), now)).await {
            Ok(Ok(session)) => session.is_some(),
            _ => return unavailable(&id),
        }
    } else {
        false
    };
    let valid_origin = if local_session {
        g.local_auth.as_ref().is_some_and(|local| {
            crate::local_auth_http::strict_origin(&headers, &local.config.origin)
        })
    } else {
        g.local_auth.as_ref().is_some_and(|local| {
            crate::local_auth_http::strict_origin(&headers, &local.config.origin)
        }) || g
            .oidc
            .as_ref()
            .is_some_and(|oidc| same_origin(&headers, oidc.redirect_uri()))
    };
    if !valid_origin {
        return error(&id, StatusCode::FORBIDDEN, "invalid_login_origin");
    }
    if let Some(value) = value
        && !matches!(
            timeout(IO_TIMEOUT, store.revoke_login_session(digest(value))).await,
            Ok(Ok(()))
        )
    {
        return unavailable(&id);
    }
    let mut out = empty(&id, StatusCode::NO_CONTENT);
    set_cookie(
        &mut out,
        SESSION_COOKIE,
        "",
        "/",
        0,
        if local_session {
            g.local_auth
                .as_ref()
                .is_some_and(|local| local.config.origin.starts_with("https://"))
        } else {
            g.oidc
                .as_ref()
                .is_some_and(|oidc| oidc.redirect_uri().starts_with("https://"))
                || g.local_auth
                    .as_ref()
                    .is_some_and(|local| local.config.origin.starts_with("https://"))
        },
    );
    out
}

pub(crate) fn empty(id: &str, status: StatusCode) -> Response {
    let mut out = Response::new(Body::empty());
    *out.status_mut() = status;
    out.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    out.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    out.headers_mut().insert(
        "x-request-id",
        HeaderValue::from_str(id).expect("request UUID"),
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cookie_rejects_shadowed_sessions() {
        let mut headers = HeaderMap::new();
        let value = token();
        headers.insert(
            header::COOKIE,
            format!("a=b; {SESSION_COOKIE}={value}").parse().unwrap(),
        );
        assert_eq!(cookie(&headers, SESSION_COOKIE), Some(value.as_str()));
        headers.append(
            header::COOKIE,
            format!("{SESSION_COOKIE}={value}").parse().unwrap(),
        );
        assert_eq!(cookie(&headers, SESSION_COOKIE), None);
    }

    #[test]
    fn callback_state_is_bound_to_browser_and_single_use() {
        let pending = LoginAttempts::default();
        assert!(
            pending
                .insert(
                    "state".into(),
                    Pending {
                        team: "example".into(),
                        invitation: None,
                        browser: digest("client"),
                        nonce: "nonce".into(),
                        verifier: "verifier".into(),
                        expires: Instant::now() + Duration::from_secs(30),
                        expected_member: None,
                        expected_session: None,
                    }
                )
                .is_ok()
        );
        assert!(pending.take("state", digest("other")).is_none());
        assert!(pending.take("state", digest("client")).is_some());
        assert!(pending.take("state", digest("client")).is_none());
    }
}
