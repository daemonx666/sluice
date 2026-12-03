use super::{
    AccountOptions, AuthFailure, OAuthSnapshot, OAuthState, Snapshot, TokenResponse, bearer_valid,
    read_token_file,
};
use reqwest::Client;
use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
#[cfg(unix)]
fn persist_token(path: &str, expected: &str, token: &str) -> Result<(), ()> {
    static FILE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = FILE_LOCK.lock().map_err(|_| ())?;
    let existing = read_token_file(path).map_err(|_| ())?;
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let path = Path::new(path);
    if existing == token {
        return fs::File::open(path.parent().ok_or(())?)
            .and_then(|dir| dir.sync_all())
            .map_err(|_| ());
    }
    if existing != expected {
        return Err(());
    }
    let parent = path.parent().ok_or(())?;
    let temporary = parent.join(format!(".sluice-token-{}", uuid::Uuid::new_v4()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .map_err(|_| ())?;
    file.write_all(token.as_bytes())
        .and_then(|_| file.sync_all())
        .map_err(|_| ())?;
    fs::rename(&temporary, path).map_err(|_| ())?;
    fs::File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| ())?;
    Ok(())
}
#[cfg(not(unix))]
fn persist_token(_: &str, _: &str, _: &str) -> Result<(), ()> {
    Err(())
}

pub(super) fn classify_oauth_error(status: reqwest::StatusCode, body: &[u8]) -> AuthFailure {
    let code = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("error").and_then(|v| v.as_str()).map(str::to_owned));
    match code.as_deref() {
        Some("invalid_grant" | "invalid_client" | "unauthorized_client") => AuthFailure::Rejected,
        Some("temporarily_unavailable" | "server_error") => AuthFailure::Temporary,
        _ if status.as_u16() == 408
            || status.as_u16() == 429
            || status.is_server_error()
            || status.is_redirection() =>
        {
            AuthFailure::Temporary
        }
        _ if status.is_client_error() => AuthFailure::Rejected,
        _ => AuthFailure::Temporary,
    }
}

pub(super) async fn exchange(
    client: &Client,
    options: &AccountOptions,
    fields: &[(&str, &str)],
    client_secret: Option<&str>,
) -> Result<TokenResponse, AuthFailure> {
    let token_url = options.token_url.as_deref().ok_or(AuthFailure::Rejected)?;
    let client_id = options.client_id.as_deref().ok_or(AuthFailure::Rejected)?;
    let mut fields = fields.to_vec();
    if client_secret.is_none() {
        fields.push(("client_id", client_id));
    }
    let mut request = client.post(token_url).form(&fields);
    if let Some(secret) = client_secret {
        // RFC 6749 requires form encoding before HTTP Basic encoding.
        let encode =
            |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
        request = request.basic_auth(encode(client_id), Some(encode(secret)));
    }
    let mut response = request.send().await.map_err(|_| AuthFailure::Temporary)?;
    let status = response.status();
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| AuthFailure::Temporary)? {
        if bytes.len().saturating_add(chunk.len()) > 65_536 {
            return Err(AuthFailure::Temporary);
        }
        bytes.extend_from_slice(&chunk);
    }
    if !status.is_success() {
        return Err(classify_oauth_error(status, &bytes));
    }
    serde_json::from_slice::<TokenResponse>(&bytes).map_err(|_| AuthFailure::Temporary)
}

pub(super) fn token_client(egress: Option<&crate::egress::Policy>) -> Result<Client, String> {
    let builder = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(15));
    let builder = match egress {
        Some(policy) => policy.http(builder)?,
        None => builder,
    };
    builder
        .build()
        .map_err(|_| "cannot create token client".into())
}

pub(super) async fn refresh_oauth(
    mut state: tokio::sync::OwnedMutexGuard<OAuthState>,
    current: Arc<std::sync::Mutex<OAuthSnapshot>>,
    client: Client,
    o: AccountOptions,
    client_secret: Option<String>,
) -> Result<(), AuthFailure> {
    if let Some(expected) = &state.pending_persist {
        persist_token(
            o.refresh_token_file
                .as_deref()
                .ok_or(AuthFailure::Temporary)?,
            expected,
            &state.refresh_token,
        )
        .map_err(|_| AuthFailure::Temporary)?;
        state.pending_persist = None;
        let mut snapshot = current.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, changed_at, pending)) = &mut snapshot.previous {
            *pending = false;
            *changed_at = Instant::now();
        }
    }
    if state.access_token.is_none() || Instant::now() >= state.refresh_at {
        if Instant::now() < state.retry_at {
            return Err(state.last_failure);
        }
        let used_refresh_token = state.refresh_token.clone();
        let form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", used_refresh_token.as_str()),
        ];
        let result = exchange(&client, &o, &form, client_secret.as_deref()).await;
        match result {
            Ok(body) => {
                // A rotated token supersedes the old token even if the access token is unusable.
                if let Some(rotated) = body
                    .refresh_token
                    .as_ref()
                    .filter(|token| !token.is_empty())
                {
                    state.refresh_token = rotated.clone();
                    if let Some(path) = &o.refresh_token_file {
                        state.pending_persist = Some(used_refresh_token.clone());
                        {
                            let mut snapshot = current.lock().unwrap_or_else(|e| e.into_inner());
                            let previous = snapshot.current.clone();
                            snapshot.current = Snapshot::OAuth {
                                client_secret: client_secret.clone(),
                                refresh_token: rotated.clone(),
                            };
                            snapshot.previous = Some((previous, Instant::now(), true));
                        }
                        persist_token(path, &used_refresh_token, rotated)
                            .map_err(|_| AuthFailure::Temporary)?;
                        state.pending_persist = None;
                        let mut snapshot = current.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some((_, changed_at, pending)) = &mut snapshot.previous {
                            *pending = false;
                            *changed_at = Instant::now();
                        }
                    }
                }
                if !body.token_type.eq_ignore_ascii_case("bearer")
                    || !bearer_valid(&body.access_token)
                {
                    state.retry_at = Instant::now() + Duration::from_secs(2);
                    state.last_failure = AuthFailure::Rejected;
                    return Err(AuthFailure::Rejected);
                }
                let ttl = body.expires_in.unwrap_or(60).min(86_400);
                if ttl == 0 {
                    return Err(AuthFailure::Rejected);
                }
                state.refresh_at = Instant::now()
                    + Duration::from_secs(ttl - (ttl / 10).clamp(1, 60).min(ttl / 2));
                state.access_token = Some(body.access_token);
            }
            Err(err) => {
                state.retry_at = Instant::now() + Duration::from_secs(2);
                state.last_failure = err;
                return Err(err);
            }
        }
    }
    Ok(())
}
