use crate::config::Config;
use axum::http::{HeaderMap, header::AUTHORIZATION};
use std::env;

pub struct Auth {
    credentials: Vec<(String, String)>,
}

impl Auth {
    pub fn load(config: &Config) -> Result<Self, String> {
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
        Ok(Self { credentials })
    }

    pub fn identify(&self, headers: &HeaderMap) -> Option<&str> {
        let mut values = headers.get_all(AUTHORIZATION).iter();
        let value = values.next()?.to_str().ok()?;
        if values.next().is_some() {
            return None;
        }
        let (scheme, key) = value.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("bearer") || key.is_empty() {
            return None;
        }
        self.credentials
            .iter()
            .find(|(_, expected)| expected == key)
            .map(|(name, _)| name.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn identifies_bearer_and_rejects_other_credentials() {
        let auth = Auth {
            credentials: vec![("team".into(), "secret".into())],
        };
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("bEaReR secret"));
        assert_eq!(auth.identify(&headers), Some("team"));
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer wrong"));
        assert_eq!(auth.identify(&headers), None);
        headers.append(AUTHORIZATION, HeaderValue::from_static("Bearer secret"));
        assert_eq!(auth.identify(&headers), None);
    }
}
