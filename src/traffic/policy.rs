use super::{Limits, TrafficConfig};
use serde::Deserialize;

/// One aggregate quota for the intersection of the configured selectors.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub id: String,
    #[serde(default)]
    pub limits: Limits,
    pub tokens: Option<super::tokens::TokenLimits>,
    #[serde(default)]
    pub shadow: bool,
    pub caller: Option<String>,
    pub team: Option<String>,
    pub member: Option<String>,
    pub key: Option<String>,
    pub model: Option<String>,
    pub upstream: Option<String>,
}

#[derive(Clone, Default)]
pub struct Identity {
    pub ip: Option<std::net::IpAddr>,
    pub team: Option<String>,
    pub member: Option<String>,
    /// Managed keys use their SHA-256 digest. Legacy keys use caller:<name>.
    pub key: String,
    /// Per-caller limits that come from the caller's relay group instead of
    /// `[traffic.callers]`; relay callers never appear there.
    pub caller_limits: Option<super::Limits>,
}

impl Rule {
    pub fn scope(&self) -> &'static str {
        if self.upstream.is_some() {
            "upstream"
        } else if self.key.is_some() && self.model.is_some() {
            "key_model"
        } else if self.caller.is_some() && self.model.is_some() {
            "caller_model"
        } else if self.key.is_some() {
            "key"
        } else if self.member.is_some() {
            "member"
        } else if self.team.is_some() {
            "team"
        } else if self.caller.is_some() {
            "caller"
        } else if self.model.is_some() {
            "model"
        } else {
            "global"
        }
    }

    /// Matches protocol-agnostic requests that have no model or upstream, so
    /// rules scoped to either can never count them.
    pub fn matches_request(&self, caller: &str, identity: &Identity) -> bool {
        self.model.is_none()
            && self.upstream.is_none()
            && self.caller.as_deref().is_none_or(|v| v == caller)
            && self
                .team
                .as_deref()
                .is_none_or(|v| identity.team.as_deref() == Some(v))
            && self
                .member
                .as_deref()
                .is_none_or(|v| identity.member.as_deref() == Some(v))
            && self.key.as_deref().is_none_or(|v| v == identity.key)
    }

    pub fn matches(
        &self,
        caller: &str,
        model: &str,
        upstream: Option<&str>,
        identity: &Identity,
    ) -> bool {
        fn matches(expected: Option<&str>, actual: Option<&str>) -> bool {
            expected.is_none() || expected == actual
        }
        matches(self.caller.as_deref(), Some(caller))
            && matches(self.model.as_deref(), Some(model))
            && matches(self.upstream.as_deref(), upstream)
            && matches(self.team.as_deref(), identity.team.as_deref())
            && matches(self.member.as_deref(), identity.member.as_deref())
            && matches(self.key.as_deref(), Some(&identity.key))
    }
}

impl TrafficConfig {
    pub(super) fn validate_rules(&self, cfg: &crate::config::Config) -> Result<(), String> {
        let mut ids = std::collections::BTreeSet::new();
        if self.rules.len() > 128 {
            return Err("too many traffic rules".into());
        }
        for rule in &self.rules {
            if !crate::usage_store::valid_identity_id(&rule.id)
                || !ids.insert(&rule.id)
                || rule.limits.empty() && rule.tokens.is_none()
                || rule.tokens.as_ref().is_some_and(|limits| !limits.valid())
                || rule
                    .caller
                    .as_ref()
                    .is_some_and(|v| !cfg.callers.contains_key(v))
                || rule
                    .model
                    .as_ref()
                    .is_some_and(|v| !cfg.models.contains_key(v))
                || rule
                    .upstream
                    .as_ref()
                    .is_some_and(|v| !cfg.upstreams.contains_key(v))
                || rule.member.is_some() && rule.team.is_none()
                || [&rule.team, &rule.member]
                    .into_iter()
                    .flatten()
                    .any(|v| !crate::usage_store::valid_identity_id(v))
                || rule.key.as_ref().is_some_and(|v| {
                    if let Some(caller) = v.strip_prefix("caller:") {
                        !cfg.callers.contains_key(caller)
                    } else {
                        v.len() != 64
                            || !v
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    }
                })
            {
                return Err(format!("invalid traffic rule: {}", rule.id));
            }
        }
        Ok(())
    }
}
