use super::{AccountSpec, env_secret, import, oauth, safe_url};
use axum::{
    Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use openidconnect::{CsrfToken, PkceCodeChallenge};
use serde::Deserialize;
use std::{
    io::{self, Write},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use tokio_util::sync::CancellationToken;
use url::Url;

const CALLBACK: &str = "/oauth/callback";
const WAIT: Duration = Duration::from_secs(300);

type CallbackResult = Result<String, &'static str>;

struct Pending {
    host: String,
    state: String,
    tx: Mutex<Option<oneshot::Sender<CallbackResult>>>,
}

#[derive(Deserialize)]
struct CallbackParams {
    state: String,
    code: Option<String>,
    error: Option<String>,
}

pub(super) fn valid_endpoint(endpoint: &str) -> bool {
    const RESERVED: &[&str] = &[
        "client_id",
        "response_type",
        "redirect_uri",
        "state",
        "scope",
        "code_challenge",
        "code_challenge_method",
    ];
    safe_url(endpoint)
        && Url::parse(endpoint).is_ok_and(|url| {
            url.query_pairs()
                .all(|(name, _)| !RESERVED.contains(&name.as_ref()))
        })
}

async fn callback(
    State(pending): State<Arc<Pending>>,
    headers: HeaderMap,
    Query(query): Query<CallbackParams>,
) -> Response {
    let valid_host = headers
        .get(header::HOST)
        .is_some_and(|host| host.as_bytes() == pending.host.as_bytes());
    if !valid_host || !bool::from(query.state.as_bytes().ct_eq(pending.state.as_bytes())) {
        return completion(StatusCode::BAD_REQUEST, "Invalid authorization callback.");
    }
    let result = match (query.code, query.error) {
        (Some(code), None)
            if !code.is_empty()
                && code.len() <= 8192
                && code.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) =>
        {
            Ok(code)
        }
        (None, Some(_)) => Err("authorization was declined"),
        _ => return completion(StatusCode::BAD_REQUEST, "Invalid authorization callback."),
    };
    let sent = pending.tx.lock().ok().and_then(|mut tx| tx.take());
    if sent.is_some_and(|tx| tx.send(result).is_ok()) {
        completion(StatusCode::OK, "Authorization received. Return to Sluice.")
    } else {
        completion(StatusCode::GONE, "Authorization is no longer pending.")
    }
}

fn completion(status: StatusCode, message: &'static str) -> Response {
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        message,
    )
        .into_response()
}

pub(crate) async fn run(
    account: &AccountSpec,
    egress: Option<&crate::egress::Config>,
) -> Result<(), String> {
    let AccountSpec::Structured(options) = account else {
        return Err("loopback authorization is not configured".into());
    };
    let settings = options
        .authorization
        .as_ref()
        .ok_or("loopback authorization is not configured")?;
    let target = Path::new(
        options
            .refresh_token_file
            .as_deref()
            .ok_or("missing OAuth token file path")?,
    );
    match std::fs::symlink_metadata(target) {
        Ok(_) => return Err("OAuth token file already exists".into()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err("could not check OAuth token file path".into()),
    }
    let client_id = options
        .client_id
        .as_deref()
        .ok_or("missing OAuth client ID")?;
    let client_secret = options
        .client_secret_env
        .as_deref()
        .map(env_secret)
        .transpose()?;
    let policy = egress.map(crate::egress::Policy::load).transpose()?;
    let client = oauth::token_client(policy.as_ref())?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(|_| "could not bind OAuth loopback listener")?;
    let host = listener
        .local_addr()
        .map_err(|_| "could not identify OAuth callback")?
        .to_string();
    let redirect = format!("http://{host}{CALLBACK}");
    let state = CsrfToken::new_random().secret().clone();
    let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
    let mut url = Url::parse(&settings.url).map_err(|_| "invalid authorization endpoint")?;
    url.query_pairs_mut().extend_pairs([
        ("response_type", "code"),
        ("client_id", client_id),
        ("redirect_uri", &redirect),
        ("state", &state),
        ("code_challenge", challenge.as_str()),
        ("code_challenge_method", "S256"),
    ]);
    if !settings.scopes.is_empty() {
        url.query_pairs_mut()
            .append_pair("scope", &settings.scopes.join(" "));
    }

    let (tx, rx) = oneshot::channel();
    let app = Router::new()
        .route(CALLBACK, get(callback))
        .with_state(Arc::new(Pending {
            host,
            state,
            tx: Mutex::new(Some(tx)),
        }));
    let output = serde_json::json!({"authorization_url": url.as_str()});
    {
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{output}")
            .and_then(|_| stdout.flush())
            .map_err(|_| "could not display OAuth authorization URL")?;
    }
    let cancel = CancellationToken::new();
    let signal = cancel.clone();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(signal.cancelled_owned())
            .await
    });
    let result = timeout(WAIT, rx).await;
    cancel.cancel();
    if timeout(Duration::from_secs(2), &mut server).await.is_err() {
        server.abort();
    }
    let code = result
        .map_err(|_| "OAuth authorization timed out")?
        .map_err(|_| "OAuth callback listener closed")??;
    let request = [
        ("grant_type", "authorization_code"),
        ("code", code.as_str()),
        ("redirect_uri", redirect.as_str()),
        ("code_verifier", verifier.secret()),
    ];
    let response = oauth::exchange(&client, options, &request, client_secret.as_deref())
        .await
        .map_err(|_| "OAuth authorization could not be exchanged")?;
    let token = response
        .refresh_token
        .as_deref()
        .filter(|token| import::valid_refresh_token(token))
        .ok_or("authorization server did not issue a usable refresh token")?;
    import::install(target, token)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_url_accepts_provider_options_and_rejects_reserved_queries() {
        assert!(valid_endpoint(
            "https://login.example.com/oauth?access_type=offline"
        ));
        assert!(!valid_endpoint(
            "https://login.example.com/oauth?%73tate=untrusted"
        ));
        assert!(!valid_endpoint("https://user@login.example.com/oauth"));
    }
}
