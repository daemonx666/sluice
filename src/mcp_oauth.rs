use crate::{admin_http::Role, gateway::Gateway, oidc::secure_url};
use axum::http::{HeaderValue, StatusCode};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, env, time::Duration};
use tokio::sync::Semaphore;

pub(crate) const ACCESS_SCOPE: &str = "mcp:access";
const STATUS_SCOPE: &str = "mcp:gateway:read";
const CLUSTER_SCOPE: &str = "mcp:cluster:read";
const USAGE_SCOPE: &str = "mcp:usage:read";
const EXTENSIONS_SCOPE: &str = "mcp:extensions:read";
const MAX_RESPONSE: usize = 16 * 1024;

pub fn tool_scope(name: &str) -> Option<&'static str> {
    match name {
        "gateway_status" => Some(STATUS_SCOPE),
        "cluster_status" => Some(CLUSTER_SCOPE),
        "query_usage" => Some(USAGE_SCOPE),
        "list_extensions" => Some(EXTENSIONS_SCOPE),
        _ => None,
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub resource: String,
    pub issuer: String,
    pub introspection_url: String,
    pub client_id: String,
    pub client_secret_env: String,
}

fn endpoint(value: &str) -> Option<Url> {
    let url = Url::parse(value).ok()?;
    let canonical = url.as_str() == value
        || (url.path() == "/" && url.as_str().strip_suffix('/') == Some(value));
    (canonical && secure_url(&url) && url.query().is_none()).then_some(url)
}

fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

fn basic_part(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

impl Config {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        let resource = endpoint(&self.resource);
        let issuer = endpoint(&self.issuer);
        let introspection = endpoint(&self.introspection_url);
        if !resource.is_some_and(|url| url.path() == "/admin/mcp")
            || !issuer
                .zip(introspection)
                .is_some_and(|(issuer, url)| issuer.origin() == url.origin())
            || [&self.resource, &self.issuer, &self.introspection_url]
                .iter()
                .any(|url| url.len() > 1024 || url.contains('"') || url.contains('\\'))
            || !valid_text(&self.client_id, 256)
            || !valid_text(&self.client_secret_env, 256)
            || !has_secret(&self.client_secret_env)
        {
            return Err("invalid management MCP OAuth configuration".into());
        }
        Ok(())
    }
}

pub struct OAuth {
    resource: String,
    issuer: String,
    introspection_url: Url,
    metadata_url: Url,
    client_id: String,
    client_secret: String,
    capacity: Semaphore,
}

pub struct Access {
    pub actor: String,
    pub role: Role,
    scopes: Option<BTreeSet<String>>,
}
impl Access {
    pub fn key(actor: String, role: Role) -> Self {
        Self {
            actor,
            role,
            scopes: None,
        }
    }

    pub fn allows(&self, scope: &str) -> bool {
        self.scopes
            .as_ref()
            .is_none_or(|scopes| scopes.contains(scope))
    }
}

#[derive(Clone, Copy)]
pub enum Error {
    Missing,
    Invalid,
    Scope(&'static str),
    Unavailable,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    Single(String),
    Multiple(Vec<String>),
}

#[derive(Deserialize)]
struct Claims {
    active: bool,
    #[serde(default)]
    aud: Option<Audience>,
    #[serde(default)]
    sub: String,
    #[serde(default)]
    iss: Option<String>,
    #[serde(default)]
    token_type: String,
    #[serde(default)]
    typ: Option<String>,
    #[serde(default)]
    scope: String,
    #[serde(default)]
    exp: u64,
    #[serde(default)]
    nbf: u64,
}

impl OAuth {
    pub fn load(config: &Config) -> Result<Self, String> {
        config.validate(&|name| env::var(name).is_ok_and(|v| valid_text(&v, 4096)))?;
        let mut metadata = endpoint(&config.resource).ok_or("invalid MCP resource")?;
        metadata.set_path("/.well-known/oauth-protected-resource/admin/mcp");
        Ok(Self {
            resource: config.resource.clone(),
            issuer: config.issuer.clone(),
            introspection_url: endpoint(&config.introspection_url)
                .ok_or("invalid MCP token introspection URL")?,
            metadata_url: metadata,
            client_id: basic_part(&config.client_id),
            client_secret: basic_part(
                &env::var(&config.client_secret_env)
                    .map_err(|_| "missing MCP token introspection secret")?,
            ),
            capacity: Semaphore::new(16),
        })
    }

    pub fn metadata(&self, extensions: bool) -> Value {
        let mut scopes = vec![ACCESS_SCOPE, STATUS_SCOPE, CLUSTER_SCOPE, USAGE_SCOPE];
        if extensions {
            scopes.push(EXTENSIONS_SCOPE);
        }
        json!({"resource":self.resource,"authorization_servers":[self.issuer],
            "bearer_methods_supported":["header"],"scopes_supported":scopes})
    }

    pub fn challenge(&self, error: Error) -> Option<HeaderValue> {
        let parameters = match error {
            Error::Missing => format!(r#"scope="{ACCESS_SCOPE}""#),
            Error::Invalid => format!(r#"error="invalid_token", scope="{ACCESS_SCOPE}""#),
            Error::Scope(scope) if scope == ACCESS_SCOPE => {
                format!(r#"error="insufficient_scope", scope="{ACCESS_SCOPE}""#)
            }
            Error::Scope(scope) => {
                format!(r#"error="insufficient_scope", scope="{ACCESS_SCOPE} {scope}""#)
            }
            Error::Unavailable => return None,
        };
        HeaderValue::from_str(&format!(
            r#"Bearer resource_metadata="{}", {parameters}"#,
            self.metadata_url
        ))
        .ok()
    }

    fn access(&self, claims: Claims, now: u64) -> Result<Access, Error> {
        if !claims.active
            || claims.exp <= now
            || claims.nbf > now
            || !claims.token_type.eq_ignore_ascii_case("bearer")
            || claims
                .typ
                .as_deref()
                .is_some_and(|typ| !matches!(typ, "Bearer" | "at+jwt"))
            || claims
                .iss
                .as_deref()
                .is_some_and(|issuer| issuer != self.issuer)
            || !valid_text(&claims.sub, 128)
            || !match claims.aud {
                Some(Audience::Single(aud)) => aud == self.resource,
                Some(Audience::Multiple(auds)) => auds.contains(&self.resource),
                None => false,
            }
        {
            return Err(Error::Invalid);
        }
        let scopes: BTreeSet<_> = claims
            .scope
            .split_ascii_whitespace()
            .map(str::to_owned)
            .collect();
        if !scopes.contains(ACCESS_SCOPE) {
            return Err(Error::Scope(ACCESS_SCOPE));
        }
        Ok(Access {
            actor: format!("oauth:{}", claims.sub),
            role: Role::Viewer,
            scopes: Some(scopes),
        })
    }

    pub async fn identify(&self, g: &Gateway, token: &str) -> Result<Access, Error> {
        if !valid_text(token, 8192) {
            return Err(Error::Invalid);
        }
        if g.egress.is_none() || !g.permits_upstream(&self.introspection_url) {
            return Err(Error::Unavailable);
        }
        let _permit = self
            .capacity
            .try_acquire()
            .map_err(|_| Error::Unavailable)?;
        let mut response = g
            .client
            .post(self.introspection_url.clone())
            .basic_auth(&self.client_id, Some(&self.client_secret))
            .form(&[("token", token), ("token_type_hint", "access_token")])
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| Error::Unavailable)?;
        if response.status() != StatusCode::OK
            || response.url() != &self.introspection_url
            || response
                .content_length()
                .is_some_and(|size| size > MAX_RESPONSE as u64)
        {
            return Err(Error::Unavailable);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| Error::Unavailable)? {
            if chunk.len() > MAX_RESPONSE.saturating_sub(bytes.len()) {
                return Err(Error::Unavailable);
            }
            bytes.extend_from_slice(&chunk);
        }
        let claims = serde_json::from_slice(&bytes).map_err(|_| Error::Unavailable)?;
        self.access(
            claims,
            crate::auth::unix_seconds().ok_or(Error::Unavailable)?,
        )
    }
}
