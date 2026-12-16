use crate::{
    admin_http::{error, response},
    auth::{secret_digest, unix_seconds},
    gateway::Gateway,
    local_auth::HashError,
    oidc_http::{SESSION_COOKIE, cookie, set_cookie, token, valid_token},
    usage_store::{ChallengeStart, IdentityError, PasswordRecord, TotpCompletion},
};
use axum::{
    Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::rand::{SecureRandom, SystemRandom};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

pub(crate) const PENDING: &str = "sluice_local_pending";
pub(crate) const TTL: u64 = 600;
pub(crate) const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    let router = router
        .route("/v1/auth/local/status", get(status))
        .route("/v1/auth/local/register", post(register))
        .route("/v1/auth/local/login", post(login))
        .route("/v1/auth/local/totp/setup", post(totp_setup))
        .route("/v1/auth/local/totp/add/start", post(totp_add_start))
        .route("/v1/auth/local/totp/verify", post(totp_verify))
        .route("/v1/auth/local/recovery-codes/reset", post(reset_codes))
        .route("/v1/auth/local/recovery-codes/verify", post(verify_code))
        .route("/v1/auth/local/factors", get(factors))
        .route("/v1/auth/local/password", post(change_password))
        .route("/v1/auth/local/password/add", post(add_password))
        .route("/v1/auth/local/totp/remove", post(remove_totp))
        .route("/v1/auth/local/passkey/remove", post(remove_passkey))
        .route("/v1/auth/local/recovery", post(recover))
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}/recovery",
            post(issue_recovery),
        );
    crate::local_passkey_http::routes(router)
}
async fn status(State(g): State<Arc<Gateway>>) -> Response {
    if g.local_auth.is_some() {
        response(
            &uuid::Uuid::new_v4().to_string(),
            StatusCode::OK,
            json!({"oidc":g.oidc.is_some()}),
        )
    } else {
        error(
            &uuid::Uuid::new_v4().to_string(),
            StatusCode::NOT_FOUND,
            "identity_login_disabled",
        )
    }
}

pub(crate) fn strict_origin(headers: &HeaderMap, origin: &str) -> bool {
    let mut values = headers.get_all(header::ORIGIN).iter();
    matches!((values.next(),values.next()),(Some(value),None) if value.as_bytes()==origin.as_bytes())
}
pub(crate) fn denied(id: &str) -> Response {
    error(id, StatusCode::UNAUTHORIZED, "identity_login_denied")
}
pub(crate) fn unavailable(id: &str) -> Response {
    error(
        id,
        StatusCode::SERVICE_UNAVAILABLE,
        "identity_login_unavailable",
    )
}
fn invalid_origin(id: &str) -> Response {
    error(id, StatusCode::FORBIDDEN, "invalid_login_origin")
}
/// New passwords outside the accepted length are a client error; a saturated
/// hashing pool is a retryable outage and never looks like a bad credential.
pub(crate) fn hash_failure(id: &str, err: HashError) -> Response {
    match err {
        HashError::Invalid => error(id, StatusCode::BAD_REQUEST, "invalid_password"),
        HashError::Busy => unavailable(id),
    }
}
pub(crate) async fn body<T: serde::de::DeserializeOwned>(req: Request) -> Option<T> {
    let content = req
        .headers()
        .get(header::CONTENT_TYPE)?
        .to_str()
        .ok()?
        .split(';')
        .next()?
        .trim();
    if !content.eq_ignore_ascii_case("application/json") {
        return None;
    }
    let bytes = timeout(IO_TIMEOUT, to_bytes(req.into_body(), 65536))
        .await
        .ok()?
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}
pub(crate) async fn admission(g: &Gateway, team: &str, member: &str) -> Result<bool, ()> {
    let ip = crate::network::client_ip().ok_or(())?;
    let local = g.local_auth.as_ref().ok_or(())?;
    if let Some(shared) = &g.distributed_traffic {
        shared
            .admit_local_auth(team, member, ip, local.attempt_limits())
            .await
    } else {
        local.admit_local(team, member, ip)
    }
}
pub(crate) fn gate(g: &Gateway, headers: &HeaderMap, id: &str) -> Result<(), Response> {
    let Some(local) = &g.local_auth else {
        return Err(error(id, StatusCode::NOT_FOUND, "identity_login_disabled"));
    };
    if !strict_origin(headers, &local.config.origin) {
        return Err(invalid_origin(id));
    }
    if g.usage.is_none() {
        return Err(unavailable(id));
    }
    Ok(())
}
async fn pending(
    g: &Gateway,
    team: &str,
    member: &str,
    record: &PasswordRecord,
    now: u64,
    id: &str,
) -> Response {
    let (Some(local), Some(store)) = (&g.local_auth, &g.usage) else {
        return unavailable(id);
    };
    let pending = token();
    match timeout(
        IO_TIMEOUT,
        store.start_local_challenge(ChallengeStart {
            team,
            member,
            record,
            digest: secret_digest(&pending),
            purpose: "login",
            state: "",
            now,
            expires: now + TTL,
        }),
    )
    .await
    {
        Ok(Ok(())) => {
            let mut out = response(id, StatusCode::OK, json!({"mfa_required":true}));
            set_cookie(
                &mut out,
                PENDING,
                &pending,
                "/v1/auth/local",
                TTL,
                local.config.origin.starts_with("https://"),
            );
            out
        }
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict)) => denied(id),
        _ => unavailable(id),
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    invitation: String,
    password: String,
}
async fn register(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let Some(input) = body::<Registration>(req).await else {
        return denied(&id);
    };
    if !valid_token(&input.invitation) {
        return denied(&id);
    }
    let invitation = secret_digest(&input.invitation);
    let invite_key = invitation
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    match admission(&g, "invitation", &invite_key).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let (Some(local), Some(store), Some(now)) = (&g.local_auth, &g.usage, unix_seconds()) else {
        return unavailable(&id);
    };
    // Spend Argon2 only on invitations that exist; the transaction below still decides.
    match timeout(IO_TIMEOUT, store.local_token_active(invitation, now, false)).await {
        Ok(Ok(true)) => {}
        Ok(Ok(false)) => return denied(&id),
        _ => return unavailable(&id),
    }
    let hash = match local.hash_password(input.password).await {
        Ok(hash) => hash,
        Err(err) => return hash_failure(&id, err),
    };
    let (team, member) = match timeout(
        IO_TIMEOUT,
        store.register_local_password(invitation, hash, now),
    )
    .await
    {
        Ok(Ok(owner)) => owner,
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict | IdentityError::Invalid)) => {
            return denied(&id);
        }
        _ => return unavailable(&id),
    };
    tracing::info!(event="identity_credential_action",action="local_register",team=%team,member=%member,request_id=%id);
    let record = PasswordRecord {
        hash: String::new(),
        credential_version: 1,
        policy_version: 1,
    };
    pending(&g, &team, &member, &record, now, &id).await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    #[serde(default)]
    team: Option<String>,
    #[serde(default)]
    member: Option<String>,
    /// A relay user's username or email address, instead of team and member.
    #[serde(default)]
    login: Option<String>,
    password: String,
}

/// Member a relay sign-in name refers to. Unknown or disabled users map to a
/// member that has no password, so the response and timing match a wrong
/// password and misses share one rate-limit bucket that no user owns.
async fn relay_member(g: &Gateway, login: String) -> Result<(String, String), ()> {
    const NOBODY: &str = "relay-login-unknown";
    let (Some(relay), Some(store)) = (g.relay.as_ref(), g.usage.as_ref()) else {
        return Err(());
    };
    let team = relay.config.public_team.clone();
    if login.len() > 320 {
        return Ok((team, NOBODY.into()));
    }
    match timeout(IO_TIMEOUT, store.relay_user_by_login(login)).await {
        Ok(Ok(Some(user)))
            if user.status == crate::relay::directory::Status::Active && user.team_id == team =>
        {
            Ok((team, user.member_id))
        }
        Ok(Ok(_)) => Ok((team, NOBODY.into())),
        _ => Err(()),
    }
}

async fn login(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let Some(input) = body::<Login>(req).await else {
        return denied(&id);
    };
    let (team, member) = match (input.team, input.member, input.login) {
        (Some(team), Some(member), None) => (team, member),
        (None, None, Some(login)) if g.relay.is_some() => match relay_member(&g, login).await {
            Ok(pair) => pair,
            Err(()) => return unavailable(&id),
        },
        _ => return denied(&id),
    };
    if !crate::usage_store::valid_identity_id(&team)
        || !crate::usage_store::valid_identity_id(&member)
        || input.password.len() > 1024
    {
        return denied(&id);
    }
    match admission(&g, &team, &member).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let (Some(local), Some(store), Some(now)) = (&g.local_auth, &g.usage, unix_seconds()) else {
        return unavailable(&id);
    };
    let record = match timeout(IO_TIMEOUT, store.local_password(&team, &member)).await {
        Ok(Ok(record)) => record,
        _ => return unavailable(&id),
    };
    let hash = record.as_ref().map(|v| v.hash.clone());
    match local.verify_password(input.password, hash).await {
        Ok(true) => {}
        Ok(false) => return denied(&id),
        Err(()) => return unavailable(&id),
    }
    let Some(record) = record else {
        return denied(&id);
    };
    pending(&g, &team, &member, &record, now, &id).await
}
fn base32(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut result = String::new();
    let mut bits = 0u32;
    let mut buffer = 0u32;
    for byte in bytes {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            result.push(ALPHABET[((buffer >> bits) & 31) as usize] as char);
        }
    }
    if bits > 0 {
        result.push(ALPHABET[((buffer << (5 - bits)) & 31) as usize] as char);
    }
    result
}
async fn totp_setup(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, &headers, &id) {
        return out;
    }
    let (Some(local), Some(store), Some(now), Some(value)) = (
        &g.local_auth,
        &g.usage,
        unix_seconds(),
        cookie(&headers, PENDING),
    ) else {
        return denied(&id);
    };
    let digest = secret_digest(value);
    let challenge = match timeout(IO_TIMEOUT, store.local_challenge(digest, now)).await {
        Ok(Ok(Some(challenge))) if matches!(challenge.purpose.as_str(), "login" | "enroll") => {
            challenge
        }
        Ok(Ok(_)) => return denied(&id),
        _ => return unavailable(&id),
    };
    match admission(&g, &challenge.team, &challenge.member).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let mut secret = [0u8; 20];
    if SystemRandom::new().fill(&mut secret).is_err() {
        return unavailable(&id);
    }
    let sealed = match local
        .keyring
        .seal(&challenge.team, &challenge.member, "totp", 1, &secret)
    {
        Ok(sealed) => sealed,
        Err(_) => return unavailable(&id),
    };
    let actor = cookie(&headers, SESSION_COOKIE).map(secret_digest);
    let encoded = base32(&secret);
    // Identity IDs are restricted to URL-safe bytes; only the separator needs escaping.
    let uri = format!(
        "otpauth://totp/Sluice:{}%2F{}?secret={encoded}&issuer=Sluice&algorithm=SHA1&digits=6&period=30",
        challenge.team, challenge.member
    );
    match timeout(
        IO_TIMEOUT,
        store.create_pending_totp(digest, sealed, actor, now),
    )
    .await
    {
        Ok(Ok(())) => response(
            &id,
            StatusCode::OK,
            json!({"secret":encoded,"otpauth_uri":uri}),
        ),
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict)) => denied(&id),
        _ => unavailable(&id),
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TotpCode {
    code: String,
}
async fn totp_verify(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let pending_cookie = cookie(req.headers(), PENDING).map(str::to_owned);
    let actor = cookie(req.headers(), SESSION_COOKIE).map(secret_digest);
    let Some(input) = body::<TotpCode>(req).await else {
        return denied(&id);
    };
    let (Some(local), Some(store), Some(now), Some(value)) =
        (&g.local_auth, &g.usage, unix_seconds(), pending_cookie)
    else {
        return denied(&id);
    };
    let digest = secret_digest(&value);
    let challenge = match timeout(IO_TIMEOUT, store.local_challenge(digest, now)).await {
        Ok(Ok(Some(challenge))) if matches!(challenge.purpose.as_str(), "login" | "enroll") => {
            challenge
        }
        Ok(Ok(_)) => return denied(&id),
        _ => return unavailable(&id),
    };
    match admission(&g, &challenge.team, &challenge.member).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let factor = match timeout(
        IO_TIMEOUT,
        store.local_totp(&challenge.team, &challenge.member),
    )
    .await
    {
        Ok(Ok(Some(factor))) => factor,
        Ok(Ok(None)) => return denied(&id),
        _ => return unavailable(&id),
    };
    let secret = match local.keyring.open(
        &challenge.team,
        &challenge.member,
        "totp",
        factor.version,
        &factor.sealed,
    ) {
        Ok(secret) => secret,
        Err(_) => return unavailable(&id),
    };
    let Some(step) =
        crate::local_auth_crypto::matching_totp_step(&secret, now, &input.code, factor.last_step)
    else {
        return denied(&id);
    };
    // Lazily move secrets sealed by a rotated-out key to the active key.
    let resealed = match local.keyring.seal(
        &challenge.team,
        &challenge.member,
        "totp",
        factor.version,
        &secret,
    ) {
        Ok(sealed) if sealed.key_id != factor.sealed.key_id => Some(sealed),
        Ok(_) => None,
        Err(_) => return unavailable(&id),
    };
    let session = token();
    match timeout(
        IO_TIMEOUT,
        store.finish_local_totp(TotpCompletion {
            challenge: digest,
            snapshot: factor,
            step,
            resealed,
            session: secret_digest(&session),
            actor,
            now,
            expires: now + 28_800,
        }),
    )
    .await
    {
        Ok(Ok(login)) => {
            tracing::info!(event="identity_login",provider="local",team=%login.team,member=%login.member,request_id=%id);
            let mut out = response(&id, StatusCode::OK, json!(login));
            let secure = local.config.origin.starts_with("https://");
            set_cookie(&mut out, SESSION_COOKIE, &session, "/", 28_800, secure);
            set_cookie(&mut out, PENDING, "", "/v1/auth/local", 0, secure);
            out
        }
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict)) => denied(&id),
        _ => unavailable(&id),
    }
}

async fn totp_add_start(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, &headers, &id) {
        return out;
    }
    let session = match crate::oidc_http::member_session(&g, &headers, &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let owner = match timeout(
        IO_TIMEOUT,
        session.store.recent_local_session(session.digest, now),
    )
    .await
    {
        Ok(Ok(Some(v))) => v,
        Ok(Ok(None)) => return error(&id, StatusCode::FORBIDDEN, "recent_authentication_required"),
        _ => return unavailable(&id),
    };
    let record = match timeout(IO_TIMEOUT, session.store.local_password(&owner.0, &owner.1)).await {
        Ok(Ok(Some(v))) => v,
        _ => return unavailable(&id),
    };
    let value = token();
    let start = ChallengeStart {
        team: &owner.0,
        member: &owner.1,
        record: &record,
        digest: secret_digest(&value),
        purpose: "enroll",
        state: "",
        now,
        expires: now + TTL,
    };
    match timeout(IO_TIMEOUT, session.store.start_local_challenge(start)).await {
        Ok(Ok(())) => {
            let mut out = response(&id, StatusCode::OK, json!({"mfa_required":true}));
            set_cookie(
                &mut out,
                PENDING,
                &value,
                "/v1/auth/local",
                TTL,
                local.config.origin.starts_with("https://"),
            );
            out
        }
        _ => unavailable(&id),
    }
}

async fn issue_recovery(
    State(g): State<Arc<Gateway>>,
    Path((team, member)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "identity_recovery_issue";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match crate::admin_http::authenticate(&g, &headers, true, &id, ACTION) {
        Ok(v) => v,
        Err(out) => return out,
    };
    if let Err((status, code)) = g.relay_member_guard(&team, &member).await {
        crate::admin_http::audit(&actor, ACTION, "forbidden", &id);
        return error(&id, status, code);
    }
    let result =
        if let (Some(_), Some(store), Some(now)) = (&g.local_auth, &g.usage, unix_seconds()) {
            let value = token();
            match timeout(
                IO_TIMEOUT,
                store.issue_local_recovery(&team, &member, secret_digest(&value), now, now + 900),
            )
            .await
            {
                Ok(Ok(())) => response(
                    &id,
                    StatusCode::CREATED,
                    json!({"recovery_token":value,"expires_at":now+900}),
                ),
                Ok(Err(IdentityError::Invalid)) => {
                    error(&id, StatusCode::BAD_REQUEST, "invalid_identity")
                }
                Ok(Err(IdentityError::NotFound)) => {
                    error(&id, StatusCode::NOT_FOUND, "identity_not_found")
                }
                _ => unavailable(&id),
            }
        } else {
            error(&id, StatusCode::NOT_FOUND, "identity_login_disabled")
        };
    crate::admin_http::audit(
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
struct Recovery {
    recovery_token: String,
    password: String,
}
async fn recover(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let Some(input) = body::<Recovery>(req).await else {
        return denied(&id);
    };
    if !valid_token(&input.recovery_token) {
        return denied(&id);
    }
    let digest = secret_digest(&input.recovery_token);
    let key = digest
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    match admission(&g, "recovery", &key).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let (Some(local), Some(store), Some(now)) = (&g.local_auth, &g.usage, unix_seconds()) else {
        return unavailable(&id);
    };
    match timeout(IO_TIMEOUT, store.local_token_active(digest, now, true)).await {
        Ok(Ok(true)) => {}
        Ok(Ok(false)) => return denied(&id),
        _ => return unavailable(&id),
    }
    let hash = match local.hash_password(input.password).await {
        Ok(hash) => hash,
        Err(err) => return hash_failure(&id, err),
    };
    match timeout(IO_TIMEOUT, store.complete_local_recovery(digest, hash, now)).await {
        Ok(Ok((team, member))) => {
            tracing::info!(event="identity_credential_action",action="recovery_complete",team=%team,member=%member,request_id=%id);
            let secure = local.config.origin.starts_with("https://");
            let mut out = crate::oidc_http::empty(&id, StatusCode::NO_CONTENT);
            set_cookie(&mut out, SESSION_COOKIE, "", "/", 0, secure);
            set_cookie(&mut out, PENDING, "", "/v1/auth/local", 0, secure);
            out
        }
        Ok(Err(IdentityError::Invalid | IdentityError::NotFound | IdentityError::Conflict)) => {
            denied(&id)
        }
        _ => unavailable(&id),
    }
}

async fn reset_codes(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, &headers, &id) {
        return out;
    }
    let session = match crate::oidc_http::member_session(&g, &headers, &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let codes = (0..10).map(|_| token()).collect::<Vec<_>>();
    let digests = codes.iter().map(|code| secret_digest(code)).collect();
    match timeout(
        IO_TIMEOUT,
        session
            .store
            .reset_recovery_codes(session.digest, digests, now),
    )
    .await
    {
        Ok(Ok(())) => {
            tracing::info!(event="identity_credential_action",action="recovery_codes_reset",team=%session.login.team,member=%session.login.member,request_id=%id);
            let mut out = response(&id, StatusCode::OK, json!({"codes":codes}));
            set_cookie(
                &mut out,
                SESSION_COOKIE,
                "",
                "/",
                0,
                local.config.origin.starts_with("https://"),
            );
            out
        }
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict)) => {
            error(&id, StatusCode::FORBIDDEN, "recent_authentication_required")
        }
        _ => unavailable(&id),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryCode {
    code: String,
}
async fn verify_code(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let pending = cookie(req.headers(), PENDING).map(str::to_owned);
    let Some(input) = body::<RecoveryCode>(req).await else {
        return denied(&id);
    };
    if !valid_token(&input.code) {
        return denied(&id);
    }
    let (Some(local), Some(store), Some(now), Some(pending)) =
        (&g.local_auth, &g.usage, unix_seconds(), pending)
    else {
        return denied(&id);
    };
    let digest = secret_digest(&pending);
    let challenge = match timeout(IO_TIMEOUT, store.local_challenge(digest, now)).await {
        Ok(Ok(Some(v))) if v.purpose == "login" => v,
        Ok(Ok(_)) => return denied(&id),
        _ => return unavailable(&id),
    };
    match admission(&g, &challenge.team, &challenge.member).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let session = token();
    match timeout(
        IO_TIMEOUT,
        store.finish_recovery_code(
            digest,
            secret_digest(&input.code),
            secret_digest(&session),
            now,
            now + 28_800,
        ),
    )
    .await
    {
        Ok(Ok(login)) => {
            tracing::info!(event="identity_login",provider="recovery_code",team=%login.team,member=%login.member,request_id=%id);
            let secure = local.config.origin.starts_with("https://");
            let mut out = response(&id, StatusCode::OK, json!(login));
            set_cookie(&mut out, SESSION_COOKIE, &session, "/", 28_800, secure);
            set_cookie(&mut out, PENDING, "", "/v1/auth/local", 0, secure);
            out
        }
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict)) => denied(&id),
        _ => unavailable(&id),
    }
}

async fn factors(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let session = match crate::oidc_http::member_session(&g, &headers, &id, false).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let totp = match timeout(
        IO_TIMEOUT,
        session
            .store
            .local_totp(&session.login.team, &session.login.member),
    )
    .await
    {
        Ok(Ok(v)) => v.is_some_and(|v| v.confirmed),
        _ => return unavailable(&id),
    };
    let keys = match timeout(
        IO_TIMEOUT,
        session
            .store
            .local_passkeys(&session.login.team, &session.login.member),
    )
    .await
    {
        Ok(Ok(v)) => v,
        _ => return unavailable(&id),
    };
    let password = match timeout(
        IO_TIMEOUT,
        session
            .store
            .local_password(&session.login.team, &session.login.member),
    )
    .await
    {
        Ok(Ok(v)) => v.is_some(),
        _ => return unavailable(&id),
    };
    let keys = keys
        .iter()
        .map(|key| URL_SAFE_NO_PAD.encode(key.cred_id()))
        .collect::<Vec<_>>();
    response(
        &id,
        StatusCode::OK,
        json!({"password":password,"totp":totp,"passkeys":keys}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewPassword {
    password: String,
}
async fn add_password(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let session = match crate::oidc_http::member_session(&g, req.headers(), &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let Some(input) = body::<NewPassword>(req).await else {
        return denied(&id);
    };
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let hash = match local.hash_password(input.password).await {
        Ok(hash) => hash,
        Err(err) => return hash_failure(&id, err),
    };
    match timeout(
        IO_TIMEOUT,
        session
            .store
            .add_local_password_from_oidc(session.digest, now, hash),
    )
    .await
    {
        Ok(Ok((team, member))) => {
            tracing::info!(event="identity_credential_action",action="local_add",team=%team,member=%member,request_id=%id);
            let record = PasswordRecord {
                hash: String::new(),
                credential_version: 1,
                policy_version: 1,
            };
            let mut out = pending(&g, &team, &member, &record, now, &id).await;
            set_cookie(
                &mut out,
                SESSION_COOKIE,
                "",
                "/",
                0,
                local.config.origin.starts_with("https://"),
            );
            out
        }
        Ok(Err(IdentityError::NotFound)) => {
            error(&id, StatusCode::FORBIDDEN, "recent_authentication_required")
        }
        Ok(Err(IdentityError::Conflict)) => error(&id, StatusCode::CONFLICT, "identity_conflict"),
        _ => unavailable(&id),
    }
}
async fn change_password(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let session = match crate::oidc_http::member_session(&g, req.headers(), &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let Some(input) = body::<NewPassword>(req).await else {
        return denied(&id);
    };
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let hash = match local.hash_password(input.password).await {
        Ok(hash) => hash,
        Err(err) => return hash_failure(&id, err),
    };
    let result = timeout(
        IO_TIMEOUT,
        session
            .store
            .change_local_password(session.digest, now, hash),
    )
    .await;
    finish_security(
        result,
        &id,
        local.config.origin.starts_with("https://"),
        "password_change",
        &session.login.team,
        &session.login.member,
    )
}
async fn remove_totp(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, &headers, &id) {
        return out;
    }
    let session = match crate::oidc_http::member_session(&g, &headers, &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let result = timeout(
        IO_TIMEOUT,
        session.store.remove_local_totp(session.digest, now),
    )
    .await;
    finish_security(
        result,
        &id,
        local.config.origin.starts_with("https://"),
        "totp_remove",
        &session.login.team,
        &session.login.member,
    )
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PasskeyId {
    credential_id: String,
}
async fn remove_passkey(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let session = match crate::oidc_http::member_session(&g, req.headers(), &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let Some(input) = body::<PasskeyId>(req).await else {
        return denied(&id);
    };
    if input.credential_id.len() > 1366 {
        return denied(&id);
    }
    let Ok(key) = URL_SAFE_NO_PAD.decode(&input.credential_id) else {
        return denied(&id);
    };
    if URL_SAFE_NO_PAD.encode(&key) != input.credential_id {
        return denied(&id);
    }
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let result = timeout(
        IO_TIMEOUT,
        session.store.remove_local_passkey(session.digest, now, key),
    )
    .await;
    finish_security(
        result,
        &id,
        local.config.origin.starts_with("https://"),
        "passkey_remove",
        &session.login.team,
        &session.login.member,
    )
}
fn finish_security(
    result: Result<Result<(), IdentityError>, tokio::time::error::Elapsed>,
    id: &str,
    secure: bool,
    action: &str,
    team: &str,
    member: &str,
) -> Response {
    match result {
        Ok(Ok(())) => {
            tracing::info!(event="identity_credential_action",action,team,member,request_id=%id);
            let mut out = crate::oidc_http::empty(id, StatusCode::NO_CONTENT);
            set_cookie(&mut out, SESSION_COOKIE, "", "/", 0, secure);
            out
        }
        Ok(Err(IdentityError::NotFound)) => {
            error(id, StatusCode::FORBIDDEN, "recent_authentication_required")
        }
        Ok(Err(IdentityError::Conflict)) => {
            error(id, StatusCode::CONFLICT, "identity_factor_required")
        }
        Ok(Err(IdentityError::Invalid)) => denied(id),
        _ => unavailable(id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_password_failures_are_not_credential_failures() {
        assert_eq!(
            hash_failure("id", HashError::Invalid).status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            hash_failure("id", HashError::Busy).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(denied("id").status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn origin_must_be_single_and_exact() {
        let mut headers = HeaderMap::new();
        assert!(!strict_origin(&headers, "https://login.example.com"));
        headers.insert(header::ORIGIN, "https://login.example.com".parse().unwrap());
        assert!(strict_origin(&headers, "https://login.example.com"));
        assert!(!strict_origin(&headers, "https://login.example.com/"));
        headers.append(header::ORIGIN, "https://login.example.com".parse().unwrap());
        assert!(!strict_origin(&headers, "https://login.example.com"));
    }
}
