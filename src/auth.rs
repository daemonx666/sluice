use crate::{config::Config, usage_store::Store};
use axum::http::{HeaderMap, header::AUTHORIZATION};
use sha2::{Digest, Sha256};
use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) const ISSUED_KEY_PREFIX: &str = "sluice_sk_";
pub(crate) type IssuedKeyDigest = [u8; 32];

pub(crate) fn secret_digest(secret: &str) -> IssuedKeyDigest {
    Sha256::digest(secret.as_bytes()).into()
}

pub(crate) fn unix_seconds() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|elapsed| elapsed.as_secs())
}

pub(crate) struct DispatchAuth<'a> {
    auth: &'a Auth,
    issued: Option<IssuedKeyDigest>,
}

impl DispatchAuth<'_> {
    pub fn digest(&self) -> Option<IssuedKeyDigest> {
        self.issued
    }

    /// Like `allows`, but tells a definite denial from a lookup failure.
    pub async fn check(&self, caller: &str) -> Result<bool, ()> {
        let Some(store) = &self.auth.identity else {
            return Ok(true);
        };
        match self.issued {
            Some(digest) => {
                let now = unix_seconds().ok_or(())?;
                let owner = store
                    .resolve_issued_key(digest, now)
                    .await
                    .map_err(|_| ())?;
                Ok(owner.as_deref() == Some(caller))
            }
            None => store.identity_allows(caller).await.map_err(|_| ()),
        }
    }

    pub async fn allows(&self, caller: &str) -> bool {
        match self.issued {
            Some(digest) => self.auth.resolve_issued(digest).await.as_deref() == Some(caller),
            None => self.auth.allows(caller).await,
        }
    }
}

pub struct Auth {
    credentials: Vec<(String, String)>,
    identity: Option<Store>,
    relay: Option<std::sync::Arc<crate::relay::Relay>>,
}

impl Auth {
    pub async fn traffic_identity(
        &self,
        caller: &str,
        issued: Option<IssuedKeyDigest>,
    ) -> Result<crate::traffic::Identity, ()> {
        let owner = match &self.identity {
            Some(store) => store.identity_owner(caller).await.map_err(|_| ())?,
            None => None,
        };
        let key = match issued {
            Some(digest) => digest.iter().map(|byte| format!("{byte:02x}")).collect(),
            None => format!("caller:{caller}"),
        };
        Ok(crate::traffic::Identity {
            ip: crate::network::client_ip(),
            team: owner.as_ref().map(|owner| owner.team.clone()),
            member: owner.map(|owner| owner.member),
            key,
            caller_limits: self
                .relay
                .as_ref()
                .and_then(|relay| relay.access(caller))
                .and_then(|access| access.group.traffic_limits()),
        })
    }

    pub fn load(
        config: &Config,
        usage: Option<&Store>,
        relay: Option<std::sync::Arc<crate::relay::Relay>>,
    ) -> Result<Self, String> {
        let mut credentials: Vec<(String, String)> = Vec::new();
        for (name, caller) in &config.callers {
            let key = env::var(&caller.key_env)
                .map_err(|_| format!("missing credential for caller {name}"))?;
            if key.is_empty() || !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
                return Err(format!("invalid credential for caller {name}"));
            }
            if credentials.iter().any(|(_, existing)| existing == &key) {
                return Err("duplicate caller credentials".into());
            }
            credentials.push((name.clone(), key));
        }
        let mut identity = None;
        if let Some(store) = usage {
            let has_bindings = store.has_identity_bindings()?;
            let management_enabled = config
                .management
                .as_ref()
                .is_some_and(|admin| admin.identity);
            let shared_authority = config
                .usage
                .as_ref()
                .is_some_and(crate::usage_store::UsageConfig::shared_authority);
            if has_bindings || management_enabled || shared_authority {
                if config.distributed_traffic.is_some() && !shared_authority {
                    return Err("team identity requires a single identity authority".into());
                }
                identity = Some(store.clone());
            }
        }
        if relay.is_some() && identity.is_none() {
            return Err("relay users require the identity store".into());
        }
        Ok(Self {
            credentials,
            identity,
            relay,
        })
    }

    pub fn configured_bearer(&self, headers: &HeaderMap) -> Option<&str> {
        self.identify_key(Self::header_key(headers, None)?)
    }

    pub(crate) fn recognizable_caller_key(
        &self,
        headers: &HeaderMap,
        native: Option<&'static str>,
    ) -> bool {
        Self::header_key(headers, native)
            .is_some_and(|key| self.contains_key(key) || issued_digest(key).is_some())
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.credentials.iter().any(|(_, existing)| existing == key)
    }

    fn header_key<'a>(headers: &'a HeaderMap, native: Option<&'static str>) -> Option<&'a str> {
        let mut bearer = headers.get_all(AUTHORIZATION).iter();
        let mut api_keys = native
            .into_iter()
            .flat_map(|name| headers.get_all(name).iter());
        let key = match (bearer.next(), api_keys.next()) {
            (Some(value), None) => {
                let (scheme, key) = value.to_str().ok()?.split_once(' ')?;
                if !scheme.eq_ignore_ascii_case("bearer") {
                    return None;
                }
                key
            }
            (None, Some(value)) => value.to_str().ok()?,
            _ => return None,
        };
        if key.is_empty() || bearer.next().is_some() || api_keys.next().is_some() {
            return None;
        }
        Some(key)
    }

    fn identify_key(&self, key: &str) -> Option<&str> {
        self.credentials
            .iter()
            .find(|(_, expected)| expected == key)
            .map(|(name, _)| name.as_str())
    }

    pub fn issued_key_digest(
        &self,
        headers: &HeaderMap,
        native: Option<&'static str>,
    ) -> Option<IssuedKeyDigest> {
        let key = Self::header_key(headers, native)?;
        if self.contains_key(key) {
            return None;
        }
        issued_digest(key)
    }

    pub fn dispatcher(&self, issued: Option<IssuedKeyDigest>) -> DispatchAuth<'_> {
        DispatchAuth { auth: self, issued }
    }

    async fn resolve_issued(&self, digest: IssuedKeyDigest) -> Option<String> {
        self.identity
            .as_ref()?
            .resolve_issued_key(digest, unix_seconds()?)
            .await
            .ok()
            .flatten()
    }

    async fn allows(&self, caller: &str) -> bool {
        match &self.identity {
            None => true,
            Some(store) => store.identity_allows(caller).await.unwrap_or(false),
        }
    }

    /// The caller behind a request's key: a configured caller, or the owner of
    /// a managed key that is either configured or an active relay user.
    pub async fn identify_with_header(
        &self,
        headers: &HeaderMap,
        native: Option<&'static str>,
    ) -> Option<String> {
        let key = Self::header_key(headers, native)?;
        if let Some(caller) = self.identify_key(key) {
            return self.allows(caller).await.then(|| caller.to_owned());
        }
        let owned = self.resolve_issued(issued_digest(key)?).await?;
        if self.credentials.iter().any(|(caller, _)| caller == &owned) {
            return Some(owned);
        }
        let (relay, store) = (self.relay.as_ref()?, self.identity.as_ref()?);
        relay.ensure_access(store, &owned).await.map(|_| owned)
    }

    pub async fn identify(&self, headers: &HeaderMap) -> Option<String> {
        self.identify_with_header(headers, None).await
    }
}

fn issued_digest(key: &str) -> Option<IssuedKeyDigest> {
    let token = key.strip_prefix(ISSUED_KEY_PREFIX)?;
    (token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| secret_digest(key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn issued_key_digest_requires_a_complete_managed_key() {
        let key = format!("{ISSUED_KEY_PREFIX}{}", "a".repeat(64));
        assert_eq!(issued_digest(&key), Some(secret_digest(&key)));
        assert_eq!(issued_digest("sluice_sk_123"), None);
        assert_eq!(issued_digest(&"a".repeat(64)), None);
    }

    #[tokio::test]
    async fn identifies_bearer_and_rejects_other_credentials() {
        let auth = Auth {
            credentials: vec![("team".into(), "secret".into())],
            identity: None,
            relay: None,
        };
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("bEaReR secret"));
        assert_eq!(auth.identify(&headers).await.as_deref(), Some("team"));
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer wrong"));
        assert_eq!(auth.identify(&headers).await, None);
        headers.append(AUTHORIZATION, HeaderValue::from_static("Bearer secret"));
        assert_eq!(auth.identify(&headers).await, None);
    }
}
