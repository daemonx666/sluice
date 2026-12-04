use crate::gateway::Gateway;
use openidconnect::{
    AccessTokenHash, AsyncHttpClient, AuthenticationContextClass, AuthorizationCode, ClientId,
    ClientSecret, CsrfToken, HttpRequest, HttpResponse, IssuerUrl, Nonce, OAuth2TokenResponse,
    PkceCodeChallenge, PkceCodeVerifier, RedirectUrl, TokenResponse,
    core::{CoreAuthenticationFlow, CoreClient, CoreProviderMetadata},
};
use serde::Deserialize;
use std::{
    env,
    future::Future,
    net::IpAddr,
    pin::Pin,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;

const MAX_RESPONSE: usize = 1024 * 1024;
const MAX_REQUEST: usize = 128 * 1024;
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub issuer: String,
    pub client_id: String,
    pub client_secret_env: String,
    pub redirect_uri: String,
    #[serde(default)]
    pub required_acr: Option<String>,
    #[serde(default)]
    pub required_amr: Vec<String>,
}

pub(crate) fn secure_url(url: &reqwest::Url) -> bool {
    let loopback = match url.host() {
        Some(url::Host::Ipv4(ip)) => IpAddr::V4(ip).is_loopback(),
        Some(url::Host::Ipv6(ip)) => IpAddr::V6(ip).is_loopback(),
        _ => false,
    };
    let userinfo = url
        .as_str()
        .split_once("://")
        .and_then(|(_, rest)| rest.split('/').next())
        .is_some_and(|authority| authority.contains('@'));
    url.host().is_some()
        && !userinfo
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || (url.scheme() == "http" && loopback))
}

fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

fn valid_factor(value: &str) -> bool {
    !value.is_empty() && value.len() <= 255 && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

impl Config {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        let issuer =
            reqwest::Url::parse(&self.issuer).map_err(|_| "invalid OIDC issuer".to_string())?;
        let redirect = reqwest::Url::parse(&self.redirect_uri)
            .map_err(|_| "invalid OIDC redirect URI".to_string())?;
        if !valid_text(&self.issuer, 4096)
            || !valid_text(&self.redirect_uri, 4096)
            || !secure_url(&issuer)
            || issuer.query().is_some()
            || !secure_url(&redirect)
            || !self.issuer.starts_with(&format!("{}://", issuer.scheme()))
            || !self
                .redirect_uri
                .starts_with(&format!("{}://", redirect.scheme()))
            || redirect.path() != "/v1/auth/oidc/callback"
            || redirect.query().is_some()
            || !valid_text(&self.client_id, 512)
            || !valid_text(&self.client_secret_env, 255)
            || self.client_secret_env.contains('=')
            || !has_secret(&self.client_secret_env)
            || self
                .required_acr
                .as_deref()
                .is_some_and(|value| !valid_factor(value))
            || self.required_amr.len() > 16
            || self.required_amr.iter().any(|value| !valid_factor(value))
            || self
                .required_amr
                .iter()
                .enumerate()
                .any(|(index, value)| self.required_amr[..index].contains(value))
        {
            return Err("invalid OIDC configuration".into());
        }
        IssuerUrl::new(self.issuer.clone()).map_err(|_| "invalid OIDC issuer".to_string())?;
        RedirectUrl::new(self.redirect_uri.clone())
            .map_err(|_| "invalid OIDC redirect URI".to_string())?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OidcError {
    Invalid,
    Unavailable,
}

pub struct Authorization {
    pub url: String,
    pub state: String,
    pub nonce: String,
    pub verifier: String,
}

pub struct Oidc {
    config: Config,
    client_secret: String,
}

struct Http {
    client: reqwest::Client,
    egress: crate::egress::Policy,
    require_https: bool,
}

impl<'a> AsyncHttpClient<'a> for Http {
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<HttpResponse, Self::Error>> + Send + 'a>>;

    fn call(&'a self, request: HttpRequest) -> Self::Future {
        Box::pin(async move {
            let fail = || std::io::Error::other("OIDC HTTP request failed");
            let (parts, body) = request.into_parts();
            if body.len() > MAX_REQUEST
                || (parts.method != openidconnect::http::Method::GET
                    && parts.method != openidconnect::http::Method::POST)
            {
                return Err(fail());
            }
            let url = reqwest::Url::parse(&parts.uri.to_string()).map_err(|_| fail())?;
            if !secure_url(&url)
                || (self.require_https && url.scheme() != "https")
                || self.egress.check_url(&url).is_err()
            {
                return Err(fail());
            }
            let operation = async {
                let mut result = self
                    .client
                    .request(parts.method, url.clone())
                    .headers(parts.headers)
                    .body(body)
                    .send()
                    .await
                    .map_err(|_| fail())?;
                if result.url() != &url
                    || result
                        .content_length()
                        .is_some_and(|n| n > MAX_RESPONSE as u64)
                {
                    return Err(fail());
                }
                let status = result.status();
                let headers = result.headers().clone();
                let mut bytes = Vec::new();
                while let Some(chunk) = result.chunk().await.map_err(|_| fail())? {
                    if chunk.len() > MAX_RESPONSE.saturating_sub(bytes.len()) {
                        return Err(fail());
                    }
                    bytes.extend_from_slice(&chunk);
                }
                let mut output = openidconnect::http::Response::builder().status(status);
                *output.headers_mut().ok_or_else(fail)? = headers;
                output.body(bytes).map_err(|_| fail())
            };
            tokio::time::timeout(HTTP_TIMEOUT, operation)
                .await
                .map_err(|_| fail())?
        })
    }
}

impl Oidc {
    pub fn load(config: &Config) -> Result<Self, String> {
        config.validate(&|name| env::var(name).is_ok_and(|v| !v.is_empty()))?;
        let client_secret = env::var(&config.client_secret_env)
            .map_err(|_| "OIDC credential unavailable".to_string())?;
        if !valid_text(&client_secret, 4096) {
            return Err("OIDC credential unavailable".into());
        }
        Ok(Self {
            config: config.clone(),
            client_secret,
        })
    }

    pub fn issuer(&self) -> &str {
        &self.config.issuer
    }
    pub fn redirect_uri(&self) -> &str {
        &self.config.redirect_uri
    }

    pub fn assurance(&self) -> Option<[u8; 32]> {
        if self.config.required_acr.is_none() && self.config.required_amr.is_empty() {
            return None;
        }
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        digest.update(b"sluice-oidc-assurance-v1");
        let mut add = |value: &str| {
            digest.update(&(value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        };
        add(&self.config.issuer);
        add(self.config.required_acr.as_deref().unwrap_or(""));
        let mut methods: Vec<&str> = self
            .config
            .required_amr
            .iter()
            .map(String::as_str)
            .collect();
        methods.sort_unstable();
        for method in methods {
            add(method);
        }
        Some(
            digest
                .finish()
                .as_ref()
                .try_into()
                .expect("SHA-256 is 32 bytes"),
        )
    }

    fn http(&self, g: &Gateway) -> Result<Http, OidcError> {
        Ok(Http {
            client: g.client.clone(),
            egress: g.egress.clone().ok_or(OidcError::Unavailable)?,
            require_https: self.config.issuer.starts_with("https://"),
        })
    }

    async fn metadata(&self, g: &Gateway) -> Result<CoreProviderMetadata, OidcError> {
        let issuer = IssuerUrl::new(self.config.issuer.clone()).map_err(|_| OidcError::Invalid)?;
        let issuer_url =
            reqwest::Url::parse(&self.config.issuer).map_err(|_| OidcError::Invalid)?;
        if !secure_url(&issuer_url) || !g.permits_upstream(&issuer_url) {
            return Err(OidcError::Unavailable);
        }
        let metadata = CoreProviderMetadata::discover_async(issuer, &self.http(g)?)
            .await
            .map_err(|_| OidcError::Unavailable)?;
        let auth = metadata.authorization_endpoint().url();
        let token = metadata.token_endpoint().ok_or(OidcError::Invalid)?.url();
        if !secure_url(auth)
            || (issuer_url.scheme() == "https" && auth.scheme() != "https")
            || auth.query().is_some()
            || !g.permits_upstream(auth)
            || !secure_url(token)
            || !g.permits_upstream(token)
        {
            return Err(OidcError::Unavailable);
        }
        Ok(metadata)
    }

    pub async fn begin(
        &self,
        g: &Gateway,
        reauthenticate: bool,
    ) -> Result<Authorization, OidcError> {
        let metadata = self.metadata(g).await?;
        let redirect =
            RedirectUrl::new(self.config.redirect_uri.clone()).map_err(|_| OidcError::Invalid)?;
        let client = CoreClient::from_provider_metadata(
            metadata,
            ClientId::new(self.config.client_id.clone()),
            Some(ClientSecret::new(self.client_secret.clone())),
        )
        .set_redirect_uri(redirect);
        let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
        let mut request = client
            .authorize_url(
                CoreAuthenticationFlow::AuthorizationCode,
                CsrfToken::new_random,
                Nonce::new_random,
            )
            .set_pkce_challenge(challenge);
        if let Some(acr) = &self.config.required_acr {
            request = request.add_auth_context_value(AuthenticationContextClass::new(acr.clone()));
        }
        if reauthenticate {
            request = request.set_max_age(Duration::ZERO);
        }
        let (url, state, nonce) = request.url();
        if !secure_url(&url) || !g.permits_upstream(&url) {
            return Err(OidcError::Unavailable);
        }
        Ok(Authorization {
            url: url.to_string(),
            state: state.secret().to_owned(),
            nonce: nonce.secret().to_owned(),
            verifier: verifier.secret().to_owned(),
        })
    }

    pub async fn verify(
        &self,
        g: &Gateway,
        code: String,
        nonce: String,
        verifier: String,
        reauthenticate: bool,
    ) -> Result<(String, Option<u64>), OidcError> {
        if !valid_text(&code, 8192)
            || !valid_text(&nonce, 1024)
            || !(43..=128).contains(&verifier.len())
            || !verifier
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
        {
            return Err(OidcError::Invalid);
        }
        let metadata = self.metadata(g).await?;
        let redirect =
            RedirectUrl::new(self.config.redirect_uri.clone()).map_err(|_| OidcError::Invalid)?;
        let client = CoreClient::from_provider_metadata(
            metadata,
            ClientId::new(self.config.client_id.clone()),
            Some(ClientSecret::new(self.client_secret.clone())),
        )
        .set_redirect_uri(redirect);
        let response = client
            .exchange_code(AuthorizationCode::new(code))
            .map_err(|_| OidcError::Invalid)?
            .set_pkce_verifier(PkceCodeVerifier::new(verifier))
            .request_async(&self.http(g)?)
            .await
            .map_err(|_| OidcError::Unavailable)?;
        let token = response.id_token().ok_or(OidcError::Invalid)?;
        let signing = token.signing_alg().map_err(|_| OidcError::Invalid)?;
        let verifier = client.id_token_verifier();
        let claims = token
            .claims(&verifier, &Nonce::new(nonce))
            .map_err(|_| OidcError::Invalid)?;
        if self.config.required_acr.as_ref().is_some_and(|required| {
            !claims
                .auth_context_ref()
                .is_some_and(|actual| actual.as_str() == required)
        }) || self.config.required_amr.iter().any(|required| {
            !claims
                .auth_method_refs()
                .is_some_and(|methods| methods.iter().any(|method| method.as_str() == required))
        }) {
            return Err(OidcError::Invalid);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| OidcError::Unavailable)?
            .as_secs();
        let issued =
            u64::try_from(claims.issue_time().timestamp()).map_err(|_| OidcError::Invalid)?;
        let auth_time = claims
            .auth_time()
            .map(|time| u64::try_from(time.timestamp()).map_err(|_| OidcError::Invalid))
            .transpose()?;
        if reauthenticate
            && auth_time.is_none_or(|time| time > now || now.saturating_sub(time) > 300)
        {
            return Err(OidcError::Invalid);
        }
        if issued > now.saturating_add(60)
            || claims
                .authorized_party()
                .is_some_and(|party| party.as_str() != self.config.client_id)
            || (claims.audiences().len() > 1 && claims.authorized_party().is_none())
        {
            return Err(OidcError::Invalid);
        }
        if let Some(expected) = claims.access_token_hash() {
            let actual = AccessTokenHash::from_token(
                response.access_token(),
                signing,
                token
                    .signing_key(&verifier)
                    .map_err(|_| OidcError::Invalid)?,
            )
            .map_err(|_| OidcError::Invalid)?;
            if !bool::from(actual.as_bytes().ct_eq(expected.as_bytes())) {
                return Err(OidcError::Invalid);
            }
        }
        let subject = claims.subject().as_str();
        if !valid_text(subject, 255) {
            return Err(OidcError::Invalid);
        }
        Ok((subject.to_owned(), auth_time))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn config_enforces_transport_and_ip_loopback() {
        let mut config = Config {
            issuer: "https://issuer.example".into(),
            client_id: "client".into(),
            client_secret_env: "OIDC_SECRET".into(),
            redirect_uri: "http://127.0.0.1:8080/v1/auth/oidc/callback".into(),
            required_acr: None,
            required_amr: vec![],
        };
        assert!(config.validate(&|_| true).is_ok());
        config.issuer = "http://localhost:8080".into();
        assert!(config.validate(&|_| true).is_err());
        config.issuer = "https://user@issuer.example".into();
        assert!(config.validate(&|_| true).is_err());
        config.issuer = "https://issuer.example?x=1".into();
        assert!(config.validate(&|_| true).is_err());
    }
    #[test]
    fn assurance_is_order_independent_and_changes_with_policy() {
        let config = Config {
            issuer: "https://issuer.example".into(),
            client_id: "client".into(),
            client_secret_env: "OIDC_SECRET".into(),
            redirect_uri: "http://127.0.0.1:8080/v1/auth/oidc/callback".into(),
            required_acr: None,
            required_amr: vec![],
        };
        let mut oidc = Oidc {
            config,
            client_secret: String::new(),
        };
        assert_eq!(oidc.assurance(), None);
        oidc.config.required_amr = vec!["pwd".into(), "otp".into()];
        let original = oidc.assurance();
        oidc.config.required_amr.reverse();
        assert_eq!(oidc.assurance(), original);
        oidc.config.required_acr = Some("urn:example:mfa".into());
        assert_ne!(oidc.assurance(), original);
        oidc.config.required_amr.push("pwd".into());
        assert!(oidc.config.validate(&|_| true).is_err());
        oidc.config.required_amr = vec!["bad value".into()];
        assert!(oidc.config.validate(&|_| true).is_err());
    }
}
