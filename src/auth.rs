use crate::{config::Config, usage_store::Store};
use axum::http::{HeaderMap, header::AUTHORIZATION};
use std::env;

pub struct Auth {
    credentials: Vec<(String, String)>,
    identity: Option<Store>,
}

impl Auth {
    pub fn load(config: &Config, usage: Option<&Store>) -> Result<Self, String> {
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
            if has_bindings || management_enabled {
                if config.distributed_traffic.is_some() {
                    return Err("team identity requires a single identity authority".into());
                }
                identity = Some(store.clone());
            }
        }
        Ok(Self {
            credentials,
            identity,
        })
    }

    pub fn configured_bearer(&self, headers: &HeaderMap) -> Option<&str> {
        self.match_headers(headers, None)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.credentials.iter().any(|(_, existing)| existing == key)
    }

    fn match_headers(&self, headers: &HeaderMap, native: Option<&'static str>) -> Option<&str> {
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
        self.identify_key(key)
    }

    fn identify_key(&self, key: &str) -> Option<&str> {
        self.credentials
            .iter()
            .find(|(_, expected)| expected == key)
            .map(|(name, _)| name.as_str())
    }

    pub async fn allows(&self, caller: &str) -> bool {
        match &self.identity {
            None => true,
            Some(store) => store.identity_allows(caller).await.unwrap_or(false),
        }
    }

    pub async fn identify_with_header(
        &self,
        headers: &HeaderMap,
        native: Option<&'static str>,
    ) -> Option<&str> {
        let caller = self.match_headers(headers, native)?;
        self.allows(caller).await.then_some(caller)
    }

    pub async fn identify(&self, headers: &HeaderMap) -> Option<&str> {
        self.identify_with_header(headers, None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[tokio::test]
    async fn identifies_bearer_and_rejects_other_credentials() {
        let auth = Auth {
            credentials: vec![("team".into(), "secret".into())],
            identity: None,
        };
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("bEaReR secret"));
        assert_eq!(auth.identify(&headers).await, Some("team"));
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer wrong"));
        assert_eq!(auth.identify(&headers).await, None);
        headers.append(AUTHORIZATION, HeaderValue::from_static("Bearer secret"));
        assert_eq!(auth.identify(&headers).await, None);
    }
}
