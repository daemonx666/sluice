pub(crate) mod authorize;
mod aws;
pub(crate) mod import;
mod oauth;
use aws::sign_aws;
use oauth::refresh_oauth;
use reqwest::{
    Client, Request,
    header::{AUTHORIZATION, HeaderValue},
};
use serde::Deserialize;
use std::{
    env, fs,
    path::Path,
    sync::Arc,
    time::{Instant, SystemTime},
};
use tokio::sync::Mutex;
use url::Url;

#[derive(Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum AccountSpec {
    Legacy(String),
    Structured(Box<AccountOptions>),
}

#[derive(Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountOptions {
    #[serde(default = "default_enabled")]
    enabled: bool,
    key_env: Option<String>,
    key_file: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    auth_header: Option<AuthHeader>,
    token_url: Option<String>,
    client_id: Option<String>,
    client_secret_env: Option<String>,
    refresh_token_env: Option<String>,
    refresh_token_file: Option<String>,
    authorization: Option<AuthorizationOptions>,
    region: Option<String>,
    service: Option<String>,
    access_key_env: Option<String>,
    secret_key_env: Option<String>,
    session_token_env: Option<String>,
}
#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AuthHeader {
    Bearer,
    XApiKey,
    XGoogApiKey,
}
#[derive(Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationOptions {
    url: String,
    #[serde(default)]
    scopes: Vec<String>,
}

impl AccountOptions {
    fn loopback_authorization_valid(&self) -> bool {
        self.authorization.as_ref().is_none_or(|settings| {
            self.kind.as_deref() == Some("oauth")
                && self.refresh_token_file.is_some()
                && authorize::valid_endpoint(&settings.url)
                && settings.scopes.len() <= 16
                && settings.scopes.iter().all(|scope| {
                    scope.len() <= 128
                        && !scope.is_empty()
                        && scope
                            .bytes()
                            .all(|byte| matches!(byte, b'!' | b'#'..=b'[' | b']'..=b'~'))
                })
        })
    }
}

fn default_enabled() -> bool {
    true
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AuthFailure {
    Rejected,
    Temporary,
}

#[derive(Clone)]
pub struct Credential {
    source: AccountSpec,
    material: Material,
}
#[derive(Clone, PartialEq)]
enum Snapshot {
    OAuth {
        client_secret: Option<String>,
        refresh_token: String,
    },
    Aws {
        access: String,
        secret: String,
        session: Option<String>,
    },
}
#[derive(Clone)]
enum Material {
    Bearer(String),
    OAuth {
        current: Arc<std::sync::Mutex<OAuthSnapshot>>,
        loaded_at: Instant,
        state: Arc<Mutex<OAuthState>>,
        client: Client,
    },
    Aws(Snapshot),
}
struct OAuthSnapshot {
    current: Snapshot,
    previous: Option<(Snapshot, Instant, bool)>,
}
struct OAuthState {
    refresh_token: String,
    access_token: Option<String>,
    refresh_at: Instant,
    retry_at: Instant,
    last_failure: AuthFailure,
    pending_persist: Option<String>,
    consecutive_rejections: u8,
}
#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    token_type: String,
    expires_in: Option<u64>,
    refresh_token: Option<String>,
}

fn valid_env(s: &str) -> bool {
    !s.is_empty() && !s.contains(['=', '\0'])
}
fn env_secret(name: &str) -> Result<String, String> {
    let value = env::var(name).map_err(|_| "credential unavailable".to_string())?;
    if value.trim().is_empty() {
        return Err("credential unavailable".into());
    }
    Ok(value)
}
fn bearer_valid(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| (0x21..=0x7e).contains(&b))
}
fn safe_url(s: &str) -> bool {
    let Ok(u) = Url::parse(s) else {
        return false;
    };
    let loopback = match u.host() {
        Some(url::Host::Domain(h)) => h.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    (u.scheme() == "https" || (u.scheme() == "http" && loopback))
        && u.host().is_some()
        && u.username().is_empty()
        && u.password().is_none()
        && u.fragment().is_none()
}
impl AccountSpec {
    pub(crate) fn token_endpoint(&self) -> Option<&str> {
        match self {
            Self::Legacy(_) => None,
            Self::Structured(options) => options.token_url.as_deref(),
        }
    }

    pub fn enabled(&self) -> bool {
        match self {
            Self::Legacy(_) => true,
            Self::Structured(o) => o.enabled,
        }
    }
    pub fn is_s3(&self) -> bool {
        matches!(self, Self::Structured(account)
            if account.enabled
                && account.kind.as_deref() == Some("aws_sigv4")
                && account.service.as_deref() == Some("s3"))
    }

    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        let env_ok =
            |s: &Option<String>| s.as_deref().is_some_and(|n| valid_env(n) && has_secret(n));
        let optional_env_ok = |s: &Option<String>| s.is_none() || env_ok(s);
        let ok = match self {
            Self::Legacy(n) => valid_env(n) && has_secret(n),
            Self::Structured(o) => {
                let kind = o.kind.as_deref().unwrap_or("bearer");
                let clean_bearer = o.token_url.is_none()
                    && o.client_id.is_none()
                    && o.client_secret_env.is_none()
                    && o.refresh_token_env.is_none()
                    && o.refresh_token_file.is_none()
                    && o.region.is_none()
                    && o.service.is_none()
                    && o.access_key_env.is_none()
                    && o.secret_key_env.is_none()
                    && o.session_token_env.is_none();
                o.loopback_authorization_valid()
                    && match kind {
                        "bearer" => {
                            clean_bearer
                                && match (&o.key_env, &o.key_file) {
                                    (Some(n), None) => {
                                        valid_env(n) && (!o.enabled || has_secret(n))
                                    }
                                    (None, Some(p)) => Path::new(p).is_absolute(),
                                    _ => false,
                                }
                        }
                        "oauth" => {
                            o.auth_header.is_none()
                                && o.key_env.is_none()
                                && o.key_file.is_none()
                                && o.region.is_none()
                                && o.service.is_none()
                                && o.access_key_env.is_none()
                                && o.secret_key_env.is_none()
                                && o.session_token_env.is_none()
                                && o.token_url.as_deref().is_some_and(safe_url)
                                && o.client_id.as_deref().is_some_and(|v| !v.is_empty())
                                && (match (&o.refresh_token_env, &o.refresh_token_file) {
                                    (Some(n), None) => {
                                        valid_env(n) && (!o.enabled || has_secret(n))
                                    }
                                    (None, Some(p)) => cfg!(unix) && Path::new(p).is_absolute(),
                                    _ => false,
                                })
                                && if o.enabled {
                                    optional_env_ok(&o.client_secret_env)
                                } else {
                                    o.client_secret_env.as_deref().is_none_or(valid_env)
                                }
                        }
                        "aws_sigv4" => {
                            o.auth_header.is_none()
                                && o.key_env.is_none()
                                && o.key_file.is_none()
                                && o.token_url.is_none()
                                && o.client_id.is_none()
                                && o.client_secret_env.is_none()
                                && o.refresh_token_env.is_none()
                                && o.refresh_token_file.is_none()
                                && o.region.as_deref().is_some_and(|v| {
                                    !v.is_empty()
                                        && v.bytes().all(|b| {
                                            b.is_ascii_lowercase()
                                                || b.is_ascii_digit()
                                                || b == b'-'
                                        })
                                })
                                && o.service.as_deref().is_some_and(|v| {
                                    !v.is_empty()
                                        && v.bytes().all(|b| {
                                            b.is_ascii_lowercase()
                                                || b.is_ascii_digit()
                                                || b == b'-'
                                        })
                                })
                                && if o.enabled {
                                    env_ok(&o.access_key_env)
                                        && env_ok(&o.secret_key_env)
                                        && optional_env_ok(&o.session_token_env)
                                } else {
                                    o.access_key_env.as_deref().is_some_and(valid_env)
                                        && o.secret_key_env.as_deref().is_some_and(valid_env)
                                        && o.session_token_env.as_deref().is_none_or(valid_env)
                                }
                        }
                        _ => false,
                    }
            }
        };
        if ok {
            Ok(())
        } else {
            Err("invalid account credential configuration".into())
        }
    }
    pub fn load(&self, oauth_client: Option<&Client>) -> Result<Credential, String> {
        let loaded_at = Instant::now();
        self.validate(&|n| env::var(n).is_ok_and(|v| !v.trim().is_empty()))?;
        if !self.enabled() {
            return Err("account is disabled".into());
        }
        let material = match self {
            Self::Legacy(n) => Material::Bearer(env_secret(n)?),
            Self::Structured(o) => match o.kind.as_deref().unwrap_or("bearer") {
                "bearer" => {
                    let key = if let Some(n) = &o.key_env {
                        env_secret(n)?
                    } else {
                        fs::read_to_string(o.key_file.as_ref().ok_or("credential unavailable")?)
                            .map_err(|_| "credential unavailable")?
                            .trim_end_matches(['\r', '\n'])
                            .to_string()
                    };
                    Material::Bearer(key)
                }
                "oauth" => {
                    let refresh_token = if let Some(name) = &o.refresh_token_env {
                        env_secret(name)?
                    } else {
                        read_token_file(
                            o.refresh_token_file
                                .as_deref()
                                .ok_or("credential unavailable")?,
                        )?
                    };
                    let client_secret = o
                        .client_secret_env
                        .as_ref()
                        .map(|n| env_secret(n))
                        .transpose()?;
                    let initial = Snapshot::OAuth {
                        client_secret,
                        refresh_token: refresh_token.clone(),
                    };
                    let client = match oauth_client {
                        Some(client) => client.clone(),
                        None => oauth::token_client(None)?,
                    };
                    Material::OAuth {
                        current: Arc::new(std::sync::Mutex::new(OAuthSnapshot {
                            current: initial,
                            previous: None,
                        })),
                        loaded_at,
                        state: Arc::new(Mutex::new(OAuthState {
                            refresh_token,
                            access_token: None,
                            refresh_at: Instant::now(),
                            retry_at: Instant::now(),
                            last_failure: AuthFailure::Temporary,
                            pending_persist: None,
                            consecutive_rejections: 0,
                        })),
                        client,
                    }
                }
                "aws_sigv4" => Material::Aws(Snapshot::Aws {
                    access: env_secret(o.access_key_env.as_ref().ok_or("credential unavailable")?)?,
                    secret: env_secret(o.secret_key_env.as_ref().ok_or("credential unavailable")?)?,
                    session: o
                        .session_token_env
                        .as_ref()
                        .map(|n| env_secret(n))
                        .transpose()?,
                }),
                _ => return Err("invalid account credential configuration".into()),
            },
        };
        if matches!(&material, Material::Bearer(key) if !bearer_valid(key)) {
            return Err("invalid bearer credential".into());
        }
        Ok(Credential {
            source: self.clone(),
            material,
        })
    }
}
impl Credential {
    pub(crate) fn is_aws(&self) -> bool {
        matches!(&self.material, Material::Aws(_))
    }
    #[cfg(test)]
    pub fn fixture_bearer() -> Self {
        Self {
            source: AccountSpec::Legacy("fixture".into()),
            material: Material::Bearer("test-secret".into()),
        }
    }
    pub fn equivalent(&self, other: &Self) -> bool {
        self.source == other.source
            && match (&self.material, &other.material) {
                (Material::Bearer(a), Material::Bearer(b)) => a == b,
                (
                    Material::OAuth { current: a, .. },
                    Material::OAuth {
                        current: b,
                        loaded_at,
                        ..
                    },
                ) => {
                    let b = b.lock().unwrap_or_else(|e| e.into_inner()).current.clone();
                    let a = a.lock().unwrap_or_else(|e| e.into_inner());
                    a.current == b
                        || a.previous
                            .as_ref()
                            .is_some_and(|(previous, changed_at, pending)| {
                                previous == &b && (*pending || *loaded_at <= *changed_at)
                            })
                }
                (Material::Aws(a), Material::Aws(b)) => a == b,
                _ => false,
            }
    }
    pub async fn authentication_rejected(&self, sent_bearer: Option<&HeaderValue>) -> bool {
        let Material::OAuth { state, .. } = &self.material else {
            return true;
        };
        let mut state = state.lock().await;
        let matches = state.access_token.as_deref().is_some_and(|token| {
            sent_bearer
                .is_some_and(|header| header.as_bytes() == format!("Bearer {token}").as_bytes())
        });
        if !matches {
            return false;
        }
        state.consecutive_rejections = state.consecutive_rejections.saturating_add(1);
        state.access_token = None;
        state.refresh_at = Instant::now();
        state.consecutive_rejections >= 2
    }
    pub async fn authentication_accepted(&self, sent_bearer: Option<&HeaderValue>) {
        let Material::OAuth { state, .. } = &self.material else {
            return;
        };
        let mut state = state.lock().await;
        let matches = state.access_token.as_deref().is_some_and(|token| {
            sent_bearer
                .is_some_and(|header| header.as_bytes() == format!("Bearer {token}").as_bytes())
        });
        if matches {
            state.consecutive_rejections = 0;
        }
    }
    pub async fn authorize(
        &self,
        _client: &Client,
        request: &mut Request,
    ) -> Result<(), AuthFailure> {
        self.authorize_for(request, None).await
    }

    pub async fn authorize_for(
        &self,
        request: &mut Request,
        key_header: Option<&'static str>,
    ) -> Result<(), AuthFailure> {
        match &self.material {
            Material::Bearer(key) => {
                let key_header = match &self.source {
                    AccountSpec::Structured(options) => match options.auth_header {
                        Some(AuthHeader::Bearer) => None,
                        Some(AuthHeader::XApiKey) => Some("x-api-key"),
                        Some(AuthHeader::XGoogApiKey) => Some("x-goog-api-key"),
                        None => key_header,
                    },
                    AccountSpec::Legacy(_) => key_header,
                };
                if let Some(name) = key_header {
                    let mut value =
                        HeaderValue::from_str(key).map_err(|_| AuthFailure::Rejected)?;
                    value.set_sensitive(true);
                    request.headers_mut().insert(name, value);
                    Ok(())
                } else {
                    set_bearer(request, key)
                }
            }
            Material::OAuth {
                current,
                state,
                client,
                ..
            } => {
                let snapshot = current
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .current
                    .clone();
                let Snapshot::OAuth { client_secret, .. } = snapshot else {
                    return Err(AuthFailure::Rejected);
                };
                let AccountSpec::Structured(o) = &self.source else {
                    return Err(AuthFailure::Rejected);
                };
                let guard = state.clone().lock_owned().await;
                if guard.pending_persist.is_none()
                    && guard.access_token.is_some()
                    && Instant::now() < guard.refresh_at
                {
                    return set_bearer(
                        request,
                        guard
                            .access_token
                            .as_deref()
                            .ok_or(AuthFailure::Temporary)?,
                    );
                }
                if guard.pending_persist.is_none() && Instant::now() < guard.retry_at {
                    return Err(guard.last_failure);
                }
                let current = current.clone();
                let client = client.clone();
                let options = o.as_ref().clone();
                tokio::spawn(async move {
                    refresh_oauth(guard, current, client, options, client_secret).await
                })
                .await
                .map_err(|_| AuthFailure::Temporary)??;
                let state = state.lock().await;
                set_bearer(
                    request,
                    state
                        .access_token
                        .as_deref()
                        .ok_or(AuthFailure::Temporary)?,
                )
            }
            Material::Aws(Snapshot::Aws {
                access,
                secret,
                session,
            }) => {
                let AccountSpec::Structured(o) = &self.source else {
                    return Err(AuthFailure::Rejected);
                };
                sign_aws(
                    request,
                    access,
                    secret,
                    session,
                    o.region.as_deref().ok_or(AuthFailure::Rejected)?,
                    o.service.as_deref().ok_or(AuthFailure::Rejected)?,
                    SystemTime::now(),
                )?;
                Ok(())
            }
            _ => Err(AuthFailure::Rejected),
        }
    }
}
fn set_bearer(request: &mut Request, key: &str) -> Result<(), AuthFailure> {
    let mut value =
        HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| AuthFailure::Rejected)?;
    value.set_sensitive(true);
    request.headers_mut().insert(AUTHORIZATION, value);
    Ok(())
}

fn read_token_file(path: &str) -> Result<String, String> {
    let token = fs::read_to_string(path).map_err(|_| "credential unavailable")?;
    let token = token.trim_end_matches(['\r', '\n']).to_owned();
    if token.is_empty() {
        return Err("credential unavailable".into());
    }
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::oauth::classify_oauth_error;
    use super::*;
    use std::time::Duration;
    #[test]
    fn aws_documented_s3_signature() {
        // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html
        let client = Client::new();
        let mut request = client
            .get("https://examplebucket.s3.amazonaws.com/test.txt")
            .header("range", "bytes=0-9")
            .header(
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
            .build()
            .unwrap();
        sign_aws(
            &mut request,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            &None,
            "us-east-1",
            "s3",
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_369_353_600),
        )
        .unwrap();
        let value = request
            .headers()
            .get(AUTHORIZATION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(value.ends_with(
            "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        ));
    }
    #[tokio::test]
    async fn cancelled_caller_does_not_cancel_refresh() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (continue_tx, continue_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut content_length = None;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((key, value)) = line.split_once(':')
                    && key.eq_ignore_ascii_case("content-length")
                {
                    content_length = Some(value.trim().parse::<usize>().unwrap());
                }
            }
            let mut body = vec![0; content_length.expect("refresh body length")];
            reader.read_exact(&mut body).await.unwrap();
            started_tx.send(()).unwrap();
            continue_rx.await.unwrap();
            let body = r#"{"access_token":"access","token_type":"Bearer","expires_in":60,"refresh_token":"rotated"}"#;
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).as_bytes()).await.unwrap();
        });
        #[derive(Deserialize)]
        struct Wrapper {
            account: AccountSpec,
        }
        let spec: Wrapper = toml::from_str(&format!("account = {{ type = 'oauth', token_url = 'http://{address}/token', client_id = 'client', refresh_token_env = 'TOKEN' }}")).unwrap();
        let initial = Snapshot::OAuth {
            client_secret: None,
            refresh_token: "initial".into(),
        };
        let state = Arc::new(Mutex::new(OAuthState {
            refresh_token: "initial".into(),
            access_token: None,
            refresh_at: Instant::now(),
            retry_at: Instant::now(),
            last_failure: AuthFailure::Temporary,
            pending_persist: None,
            consecutive_rejections: 0,
        }));
        let credential = Credential {
            source: spec.account,
            material: Material::OAuth {
                current: Arc::new(std::sync::Mutex::new(OAuthSnapshot {
                    current: initial,
                    previous: None,
                })),
                loaded_at: Instant::now(),
                state: state.clone(),
                client: Client::new(),
            },
        };
        let task = tokio::spawn(async move {
            let client = Client::new();
            let mut request = client.get("http://127.0.0.1/").build().unwrap();
            credential.authorize(&client, &mut request).await
        });
        started_rx.await.unwrap();
        task.abort();
        continue_tx.send(()).unwrap();
        server.await.unwrap();
        let guard = tokio::time::timeout(Duration::from_secs(2), state.lock())
            .await
            .unwrap();
        assert_eq!(guard.refresh_token, "rotated");
        assert_eq!(guard.access_token.as_deref(), Some("access"));
    }
    #[tokio::test]
    async fn stale_unauthorized_does_not_invalidate_new_token() {
        let state = Arc::new(Mutex::new(OAuthState {
            refresh_token: "refresh".into(),
            access_token: Some("one".into()),
            refresh_at: Instant::now(),
            retry_at: Instant::now(),
            last_failure: AuthFailure::Temporary,
            pending_persist: None,
            consecutive_rejections: 0,
        }));
        let credential = Credential {
            source: AccountSpec::Legacy("fixture".into()),
            material: Material::OAuth {
                current: Arc::new(std::sync::Mutex::new(OAuthSnapshot {
                    current: Snapshot::OAuth {
                        client_secret: None,
                        refresh_token: "refresh".into(),
                    },
                    previous: None,
                })),
                loaded_at: Instant::now(),
                state: state.clone(),
                client: Client::new(),
            },
        };
        let old = HeaderValue::from_static("Bearer one");
        assert!(!credential.authentication_rejected(Some(&old)).await);
        state.lock().await.access_token = Some("two".into());
        assert!(!credential.authentication_rejected(Some(&old)).await);
        let new = HeaderValue::from_static("Bearer two");
        assert!(credential.authentication_rejected(Some(&new)).await);
    }
    #[test]
    fn reload_recognizes_snapshot_read_before_rotation() {
        let make = |token: &str, loaded_at: Instant| {
            let snapshot = Snapshot::OAuth {
                client_secret: None,
                refresh_token: token.into(),
            };
            Credential {
                source: AccountSpec::Legacy("same".into()),
                material: Material::OAuth {
                    current: Arc::new(std::sync::Mutex::new(OAuthSnapshot {
                        current: snapshot,
                        previous: None,
                    })),
                    loaded_at,
                    state: Arc::new(Mutex::new(OAuthState {
                        refresh_token: token.into(),
                        access_token: None,
                        refresh_at: Instant::now(),
                        retry_at: Instant::now(),
                        last_failure: AuthFailure::Temporary,
                        pending_persist: None,
                        consecutive_rejections: 0,
                    })),
                    client: Client::new(),
                },
            }
        };
        let changed_at = Instant::now();
        let existing = make("new", changed_at);
        if let Material::OAuth { current, .. } = &existing.material {
            current.lock().unwrap().previous = Some((
                Snapshot::OAuth {
                    client_secret: None,
                    refresh_token: "old".into(),
                },
                changed_at,
                false,
            ));
        }
        let stale = make("old", changed_at - Duration::from_secs(1));
        let later = make("old", changed_at + Duration::from_secs(1));
        assert!(existing.equivalent(&stale));
        assert!(!existing.equivalent(&later));
    }
    #[test]
    fn oauth_errors_classify_retryable_and_rejected() {
        assert_eq!(
            classify_oauth_error(
                reqwest::StatusCode::BAD_REQUEST,
                br#"{"error":"invalid_grant"}"#
            ),
            AuthFailure::Rejected
        );
        assert_eq!(
            classify_oauth_error(
                reqwest::StatusCode::BAD_REQUEST,
                br#"{"error":"temporarily_unavailable"}"#
            ),
            AuthFailure::Temporary
        );
        assert_eq!(
            classify_oauth_error(reqwest::StatusCode::REQUEST_TIMEOUT, b""),
            AuthFailure::Temporary
        );
    }
    #[test]
    fn accepts_legacy_and_disabled_without_secret() {
        #[derive(Deserialize)]
        struct Wrapper {
            account: AccountSpec,
        }
        let legacy: Wrapper = toml::from_str("account = 'ENV' ").unwrap();
        assert!(legacy.account.validate(&|_| true).is_ok());
        let disabled: Wrapper =
            toml::from_str("account = { enabled = false, key_env = 'ENV' }").unwrap();
        assert!(!disabled.account.enabled());
        assert!(disabled.account.validate(&|_| false).is_ok());
    }

    #[tokio::test]
    async fn static_auth_header_override_applies_to_probe_and_gateway() {
        #[derive(Deserialize)]
        struct Wrapper {
            account: AccountSpec,
        }
        let parse = |header: &str| -> AccountSpec {
            toml::from_str::<Wrapper>(&format!(
                "account = {{ key_env = 'TOKEN', auth_header = '{header}' }}"
            ))
            .unwrap()
            .account
        };
        let client = Client::new();
        for (name, expected) in [
            ("bearer", "authorization"),
            ("x_api_key", "x-api-key"),
            ("x_goog_api_key", "x-goog-api-key"),
        ] {
            let spec = parse(name);
            assert!(spec.validate(&|_| true).is_ok());
            let credential = Credential {
                source: spec,
                material: Material::Bearer("secret".into()),
            };
            let mut probe = client.get("http://localhost/").build().unwrap();
            credential.authorize(&client, &mut probe).await.unwrap();
            assert!(probe.headers().contains_key(expected));
            let mut gateway = client.get("http://localhost/").build().unwrap();
            credential
                .authorize_for(&mut gateway, Some("x-api-key"))
                .await
                .unwrap();
            assert!(gateway.headers().contains_key(expected));
            assert_eq!(gateway.headers().len(), 1);
        }
        let a = Credential {
            source: parse("bearer"),
            material: Material::Bearer("secret".into()),
        };
        let b = Credential {
            source: parse("x_api_key"),
            material: Material::Bearer("secret".into()),
        };
        assert!(!a.equivalent(&b));
        for fields in [
            "type = 'oauth', token_url = 'https://example.com/token', client_id = 'client', refresh_token_env = 'TOKEN'",
            "type = 'aws_sigv4', region = 'us-east-1', service = 'bedrock', access_key_env = 'ACCESS', secret_key_env = 'SECRET'",
        ] {
            let valid: Wrapper = toml::from_str(&format!("account = {{ {fields} }}")).unwrap();
            assert!(valid.account.validate(&|_| true).is_ok());
            let invalid: Wrapper =
                toml::from_str(&format!("account = {{ {fields}, auth_header = 'bearer' }}"))
                    .unwrap();
            assert!(invalid.account.validate(&|_| true).is_err());
        }
        assert!(
            toml::from_str::<Wrapper>("account = { key_env = 'TOKEN', auth_header = 'other' }")
                .is_err()
        );
    }
}
