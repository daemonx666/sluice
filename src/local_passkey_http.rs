use crate::{
    admin_http::{error, response},
    auth::{secret_digest, unix_seconds},
    gateway::Gateway,
    local_auth::LocalAuth,
    local_auth_http::{IO_TIMEOUT, PENDING, TTL, admission, body, denied, gate, unavailable},
    oidc_http::{SESSION_COOKIE, cookie, empty, member_session, set_cookie, token},
    usage_store::{ChallengeStart, IdentityError},
};
use axum::{
    Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::post,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::rand::{SecureRandom, SystemRandom};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::time::timeout;
use webauthn_rs::prelude::{
    PasskeyAuthentication, PasskeyRegistration, PublicKeyCredential, RegisterPublicKeyCredential,
    RequestChallengeResponse,
};

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route(
            "/v1/auth/local/passkey/register/start",
            post(register_start),
        )
        .route(
            "/v1/auth/local/passkey/register/finish",
            post(register_finish),
        )
        .route("/v1/auth/local/passkey/login/start", post(login_start))
        .route("/v1/auth/local/passkey/login/finish", post(login_finish))
}

fn add_pending(out: &mut Response, token: &str, secure: bool) {
    set_cookie(out, PENDING, token, "/v1/auth/local", TTL, secure);
}

/// Members without a usable passkey receive options of the same shape as a real
/// start, with a keyring-derived credential ID and an unstored pending token, so
/// the start endpoint does not reveal which team members have passkeys. Finishing
/// fails like any other unknown challenge.
fn decoy(local: &LocalAuth, team: &str, member: &str, id: &str) -> Response {
    let mut challenge = [0u8; 32];
    if SystemRandom::new().fill(&mut challenge).is_err() {
        return unavailable(id);
    }
    let timeout_ms =
        u32::try_from(webauthn_rs::DEFAULT_AUTHENTICATOR_TIMEOUT.as_millis()).unwrap_or(300_000);
    let options = json!({"publicKey":{
        "challenge": URL_SAFE_NO_PAD.encode(challenge),
        "timeout": timeout_ms,
        "rpId": local.config.rp_id,
        "allowCredentials": local
            .decoy_credentials(team, member)
            .into_iter()
            .map(|id| json!({"type": "public-key", "id": URL_SAFE_NO_PAD.encode(id)}))
            .collect::<Vec<_>>(),
        "userVerification": "required",
    }});
    // Round-trip through the library type so the encoding matches real starts.
    let Ok(options) = serde_json::from_value::<RequestChallengeResponse>(options) else {
        return unavailable(id);
    };
    let mut out = response(id, StatusCode::OK, request_options(&options));
    add_pending(&mut out, &token(), local.config.secure());
    out
}

/// Stored transports differ per authenticator and would let a caller tell real
/// starts from decoys, so neither response carries them; browsers then try
/// every transport, which only costs a slightly broader prompt.
fn request_options(options: &RequestChallengeResponse) -> serde_json::Value {
    let mut value = json!(options);
    if let Some(list) = value
        .pointer_mut("/publicKey/allowCredentials")
        .and_then(serde_json::Value::as_array_mut)
    {
        for item in list {
            if let Some(entry) = item.as_object_mut() {
                entry.remove("transports");
            }
        }
    }
    value
}

/// A failed ceremony consumes its challenge; the client must start again.
async fn reject(store: &crate::usage_store::Store, digest: [u8; 32], id: &str) -> Response {
    match timeout(IO_TIMEOUT, store.discard_local_challenge(digest)).await {
        Ok(Ok(())) => denied(id),
        _ => unavailable(id),
    }
}

async fn register_start(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, &headers, &id) {
        return out;
    }
    let session = match member_session(&g, &headers, &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let (Some(local), Some(now)) = (&g.local_auth, unix_seconds()) else {
        return unavailable(&id);
    };
    let recent = match timeout(
        IO_TIMEOUT,
        session.store.recent_local_session(session.digest, now),
    )
    .await
    {
        Ok(Ok(Some(owner))) => owner,
        Ok(Ok(None)) => return error(&id, StatusCode::FORBIDDEN, "recent_authentication_required"),
        _ => return unavailable(&id),
    };
    if recent != (session.login.team.clone(), session.login.member.clone()) {
        return denied(&id);
    }
    let record = match timeout(
        IO_TIMEOUT,
        session.store.local_password(&recent.0, &recent.1),
    )
    .await
    {
        Ok(Ok(Some(v))) => v,
        _ => return unavailable(&id),
    };
    let keys = match timeout(
        IO_TIMEOUT,
        session.store.local_passkeys(&recent.0, &recent.1),
    )
    .await
    {
        Ok(Ok(keys)) => keys,
        _ => return unavailable(&id),
    };
    let excluded = keys
        .iter()
        .map(|key| key.cred_id().clone())
        .collect::<Vec<_>>();
    let mut hasher = Sha256::new();
    hasher.update(b"sluice-passkey-user-v1\0");
    hasher.update((recent.0.len() as u32).to_be_bytes());
    hasher.update(recent.0.as_bytes());
    hasher.update(recent.1.as_bytes());
    let digest = hasher.finalize();
    let mut user = [0u8; 16];
    user.copy_from_slice(&digest[..16]);
    let display = format!("{} / {}", recent.0, recent.1);
    let (options, state) = match local.webauthn.start_passkey_registration(
        uuid::Uuid::from_bytes(user),
        &display,
        &display,
        Some(excluded),
    ) {
        Ok(v) => v,
        Err(_) => return unavailable(&id),
    };
    let state = match serde_json::to_string(&state) {
        Ok(v) => v,
        Err(_) => return unavailable(&id),
    };
    let pending = token();
    match timeout(
        IO_TIMEOUT,
        session.store.start_local_challenge(ChallengeStart {
            team: &recent.0,
            member: &recent.1,
            record: &record,
            digest: secret_digest(&pending),
            purpose: "webauthn_registration",
            state: &state,
            now,
            expires: now + TTL,
        }),
    )
    .await
    {
        Ok(Ok(())) => {
            let mut out = response(&id, StatusCode::OK, json!(options));
            add_pending(
                &mut out,
                &pending,
                local.config.origin.starts_with("https://"),
            );
            out
        }
        _ => unavailable(&id),
    }
}

async fn register_finish(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let session = match member_session(&g, req.headers(), &id, true).await {
        Ok(v) => v,
        Err(out) => return *out,
    };
    let pending = cookie(req.headers(), PENDING).map(str::to_owned);
    let Some(input) = body::<RegisterPublicKeyCredential>(req).await else {
        return denied(&id);
    };
    let (Some(local), Some(now), Some(pending)) = (&g.local_auth, unix_seconds(), pending) else {
        return denied(&id);
    };
    let digest = secret_digest(&pending);
    let challenge = match timeout(IO_TIMEOUT, session.store.local_challenge(digest, now)).await {
        Ok(Ok(Some(v))) if v.purpose == "webauthn_registration" => v,
        Ok(Ok(_)) => return denied(&id),
        _ => return unavailable(&id),
    };
    if challenge.team != session.login.team || challenge.member != session.login.member {
        return denied(&id);
    }
    let state: PasskeyRegistration = match serde_json::from_str(&challenge.state) {
        Ok(v) => v,
        Err(_) => return unavailable(&id),
    };
    let passkey = match local.webauthn.finish_passkey_registration(&input, &state) {
        Ok(v) => v,
        Err(_) => return reject(session.store, digest, &id).await,
    };
    match timeout(
        IO_TIMEOUT,
        session
            .store
            .register_local_passkey(digest, session.digest, passkey, now),
    )
    .await
    {
        Ok(Ok(())) => {
            tracing::info!(event="identity_credential_action",action="passkey_register",team=%challenge.team,member=%challenge.member,request_id=%id);
            let secure = local.config.origin.starts_with("https://");
            let mut out = empty(&id, StatusCode::NO_CONTENT);
            set_cookie(&mut out, PENDING, "", "/v1/auth/local", 0, secure);
            set_cookie(&mut out, SESSION_COOKIE, "", "/", 0, secure);
            out
        }
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict)) => denied(&id),
        _ => unavailable(&id),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    team: String,
    member: String,
}
async fn login_start(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let Some(input) = body::<Identity>(req).await else {
        return denied(&id);
    };
    if !crate::usage_store::valid_identity_id(&input.team)
        || !crate::usage_store::valid_identity_id(&input.member)
    {
        return denied(&id);
    }
    match admission(&g, &input.team, &input.member).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let (Some(local), Some(store), Some(now)) = (&g.local_auth, &g.usage, unix_seconds()) else {
        return unavailable(&id);
    };
    let record = match timeout(IO_TIMEOUT, store.local_password(&input.team, &input.member)).await {
        Ok(Ok(Some(v))) => v,
        Ok(Ok(None)) => return decoy(local, &input.team, &input.member, &id),
        _ => return unavailable(&id),
    };
    let keys = match timeout(IO_TIMEOUT, store.local_passkeys(&input.team, &input.member)).await {
        Ok(Ok(v)) if !v.is_empty() => v,
        Ok(Ok(_)) => return decoy(local, &input.team, &input.member, &id),
        _ => return unavailable(&id),
    };
    let (options, state) = match local.webauthn.start_passkey_authentication(&keys) {
        Ok(v) => v,
        Err(_) => return unavailable(&id),
    };
    let state = match serde_json::to_string(&state) {
        Ok(v) => v,
        Err(_) => return unavailable(&id),
    };
    let pending = token();
    match timeout(
        IO_TIMEOUT,
        store.start_local_challenge(ChallengeStart {
            team: &input.team,
            member: &input.member,
            record: &record,
            digest: secret_digest(&pending),
            purpose: "webauthn_authentication",
            state: &state,
            now,
            expires: now + TTL,
        }),
    )
    .await
    {
        Ok(Ok(())) => {
            let mut out = response(&id, StatusCode::OK, request_options(&options));
            add_pending(
                &mut out,
                &pending,
                local.config.origin.starts_with("https://"),
            );
            out
        }
        _ => unavailable(&id),
    }
}

async fn login_finish(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    if let Err(out) = gate(&g, req.headers(), &id) {
        return out;
    }
    let pending = cookie(req.headers(), PENDING).map(str::to_owned);
    let Some(input) = body::<PublicKeyCredential>(req).await else {
        return denied(&id);
    };
    let (Some(local), Some(store), Some(now), Some(pending)) =
        (&g.local_auth, &g.usage, unix_seconds(), pending)
    else {
        return denied(&id);
    };
    let digest = secret_digest(&pending);
    let challenge = match timeout(IO_TIMEOUT, store.local_challenge(digest, now)).await {
        Ok(Ok(Some(v))) if v.purpose == "webauthn_authentication" => v,
        Ok(Ok(_)) => return denied(&id),
        _ => return unavailable(&id),
    };
    match admission(&g, &challenge.team, &challenge.member).await {
        Ok(true) => {}
        Ok(false) => return error(&id, StatusCode::TOO_MANY_REQUESTS, "identity_rate_limited"),
        Err(()) => return unavailable(&id),
    }
    let state: PasskeyAuthentication = match serde_json::from_str(&challenge.state) {
        Ok(v) => v,
        Err(_) => return unavailable(&id),
    };
    let result = match local.webauthn.finish_passkey_authentication(&input, &state) {
        Ok(v) if v.user_verified() => v,
        _ => return reject(store, digest, &id).await,
    };
    let session = token();
    match timeout(
        IO_TIMEOUT,
        store.finish_local_passkey(digest, result, secret_digest(&session), now, now + 28_800),
    )
    .await
    {
        Ok(Ok(login)) => {
            tracing::info!(event="identity_login",provider="passkey",team=%login.team,member=%login.member,request_id=%id);
            let secure = local.config.origin.starts_with("https://");
            let mut out = response(&id, StatusCode::OK, json!(login));
            set_cookie(&mut out, SESSION_COOKIE, &session, "/", 28_800, secure);
            set_cookie(&mut out, PENDING, "", "/v1/auth/local", 0, secure);
            out
        }
        Ok(Err(IdentityError::NotFound | IdentityError::Conflict | IdentityError::Invalid)) => {
            denied(&id)
        }
        _ => unavailable(&id),
    }
}
