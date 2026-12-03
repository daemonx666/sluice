use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use url::Url;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub models: BTreeMap<String, Vec<Target>>,
    pub upstreams: BTreeMap<String, Upstream>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    upstream: String,
    model: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upstream {
    base_url: String,
    accounts: BTreeMap<String, String>,
}

impl Config {
    pub fn validate(&self, has_secret: impl Fn(&str) -> bool) -> Result<(), String> {
        if self.models.is_empty() || self.upstreams.is_empty() {
            return Err("models and upstreams must both have entries".into());
        }
        for (name, upstream) in &self.upstreams {
            let url = Url::parse(&upstream.base_url)
                .map_err(|_| format!("upstreams.{name}.base_url is invalid"))?;
            if name.trim().is_empty()
                || !matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(format!("invalid upstream name or base_url for '{name}'"));
            }
            if upstream.accounts.is_empty() {
                return Err(format!("upstreams.{name}.accounts is empty"));
            }
            for (account, variable) in &upstream.accounts {
                if account.trim().is_empty()
                    || variable.is_empty()
                    || variable.contains(['=', '\0'])
                    || !has_secret(variable)
                {
                    return Err(format!(
                        "missing or invalid credential for upstreams.{name}.accounts.{account}"
                    ));
                }
            }
        }
        for (alias, targets) in &self.models {
            if alias.trim().is_empty() || targets.is_empty() {
                return Err(format!("invalid or empty model alias '{alias}'"));
            }
            let mut seen = BTreeSet::new();
            for target in targets {
                if !self.upstreams.contains_key(&target.upstream)
                    || target.model.trim().is_empty()
                    || !seen.insert((&target.upstream, &target.model))
                {
                    return Err(format!(
                        "unknown, empty or duplicate target in models.{alias}"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Config {
        toml::from_str(include_str!("../sluice.example.toml")).unwrap()
    }

    #[test]
    fn example_resolves_its_account_and_model() {
        assert!(sample().validate(|key| key == "SLUICE_PRIMARY_KEY").is_ok());
    }

    #[test]
    fn rejects_missing_credentials_and_unknown_targets() {
        let mut config = sample();
        assert!(
            config
                .validate(|_| false)
                .unwrap_err()
                .contains("accounts.team-a")
        );
        config.models.get_mut("team-chat").unwrap()[0].upstream = "unknown".into();
        assert!(
            config
                .validate(|_| true)
                .unwrap_err()
                .contains("models.team-chat")
        );
    }

    #[test]
    fn rejects_credentials_in_upstream_urls() {
        let mut config = sample();
        config.upstreams.get_mut("primary").unwrap().base_url =
            "https://user:secret@example.com/".into();
        let error = config.validate(|_| true).unwrap_err();
        assert!(!error.contains("secret"));
    }
}
