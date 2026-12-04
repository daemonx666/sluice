use super::schema;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use url::Url;

fn default_sessions() -> usize {
    256
}
fn default_sessions_per_key() -> usize {
    8
}
fn default_session_ttl() -> u64 {
    1800
}
fn default_concurrent_calls() -> usize {
    32
}
fn default_calls_per_key() -> usize {
    8
}
fn default_queued_calls() -> usize {
    64
}
fn default_queue_timeout() -> u64 {
    2000
}
fn default_calls_per_session() -> usize {
    4
}
fn default_control_rate() -> u32 {
    120
}
fn default_page_size() -> usize {
    50
}
fn default_call_timeout() -> u64 {
    30
}
fn default_idle() -> u64 {
    10
}
fn default_write_timeout() -> u64 {
    10
}
fn default_request_bytes() -> usize {
    64 * 1024
}
fn default_response_bytes() -> usize {
    1024 * 1024
}
fn default_event_bytes() -> usize {
    256 * 1024
}
fn default_stream_bytes() -> usize {
    2 * 1024 * 1024
}
fn default_schema_bytes() -> usize {
    16 * 1024
}
fn default_progress_events() -> usize {
    64
}
fn default_discovery_ttl() -> u64 {
    30
}

/// Business MCP proxy settings. Every limit is bounded at load time so a
/// configuration typo cannot turn into an unbounded buffer or session table.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub allowed_origins: BTreeSet<String>,
    #[serde(default = "default_sessions")]
    pub max_sessions: usize,
    #[serde(default = "default_sessions_per_key")]
    pub max_sessions_per_key: usize,
    #[serde(default = "default_session_ttl")]
    pub session_ttl_seconds: u64,
    #[serde(default = "default_concurrent_calls")]
    pub max_concurrent_calls: usize,
    /// Calls one key may run at once, so a single key cannot take every slot.
    #[serde(default = "default_calls_per_key")]
    pub max_concurrent_calls_per_key: usize,
    #[serde(default = "default_queued_calls")]
    pub max_queued_calls: usize,
    #[serde(default = "default_queue_timeout")]
    pub queue_timeout_ms: u64,
    #[serde(default = "default_calls_per_session")]
    pub max_calls_per_session: usize,
    #[serde(default = "default_control_rate")]
    pub control_requests_per_minute: u32,
    #[serde(default = "default_page_size")]
    pub list_page_size: usize,
    #[serde(default = "default_call_timeout")]
    pub call_timeout_seconds: u64,
    #[serde(default = "default_idle")]
    pub stream_idle_seconds: u64,
    #[serde(default = "default_write_timeout")]
    pub write_timeout_seconds: u64,
    #[serde(default = "default_request_bytes")]
    pub max_request_bytes: usize,
    #[serde(default = "default_response_bytes")]
    pub max_response_bytes: usize,
    #[serde(default = "default_event_bytes")]
    pub max_event_bytes: usize,
    #[serde(default = "default_stream_bytes")]
    pub max_stream_bytes: usize,
    #[serde(default = "default_schema_bytes")]
    pub max_schema_bytes: usize,
    #[serde(default = "default_progress_events")]
    pub max_progress_events: usize,
    #[serde(default = "default_discovery_ttl")]
    pub discovery_ttl_seconds: u64,
    pub services: BTreeMap<String, Service>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Service {
    /// Complete remote MCP endpoint. Clients can never supply or change it.
    pub endpoint: String,
    /// Environment variable holding the upstream credential. It is never the
    /// caller's token.
    pub credential_env: String,
    pub tools: BTreeMap<String, Tool>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Tool {
    pub remote_name: String,
    /// Shown to callers instead of the upstream description, which is data
    /// from another party.
    pub description: String,
    pub input_schema: Value,
    pub output_schema: Option<Value>,
    /// Explicit fixed price per call in micros of the pricing currency.
    pub price_micros: Option<u64>,
    /// Caller names allowed to use the tool; empty means nobody.
    #[serde(default)]
    pub callers: BTreeSet<String>,
    /// Optional narrowing by team, `team/member` or key digest.
    #[serde(default)]
    pub teams: BTreeSet<String>,
    #[serde(default)]
    pub members: BTreeSet<String>,
    #[serde(default)]
    pub keys: BTreeSet<String>,
}

/// The authenticated identity a request acts as.
pub struct Principal<'a> {
    pub caller: &'a str,
    pub team: Option<&'a str>,
    pub member: Option<&'a str>,
    pub key: &'a str,
}

impl Tool {
    /// Intersects the caller, team/member and key scopes. A missing scope
    /// list narrows nothing, except `callers`, which must always match.
    pub fn permits(&self, who: &Principal<'_>) -> bool {
        self.callers.contains(who.caller)
            && (self.teams.is_empty() || who.team.is_some_and(|team| self.teams.contains(team)))
            && (self.members.is_empty()
                || who.team.zip(who.member).is_some_and(|(team, member)| {
                    self.members.contains(&format!("{team}/{member}"))
                }))
            && (self.keys.is_empty() || self.keys.contains(who.key))
    }
}

fn valid_name(value: &str, max: usize, extra: &[char]) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || extra.contains(&c))
}

fn loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn valid_origin(value: &str) -> bool {
    Url::parse(value).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && value == url.origin().ascii_serialization()
    })
}

impl Service {
    pub fn endpoint_url(&self) -> Result<Url, String> {
        let url = Url::parse(&self.endpoint).map_err(|_| "invalid endpoint URL")?;
        if url.query().is_some() || url.fragment().is_some() {
            return Err("endpoint must not carry a query or fragment".into());
        }
        Ok(url)
    }
}

impl Config {
    /// Fingerprint of everything that decides which tools exist and who may
    /// use them. Pagination cursors are bound to it.
    pub fn generation(&self) -> String {
        let digest = Sha256::digest(format!("{self:?}").as_bytes());
        digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
    }

    pub fn validate(
        &self,
        cfg: &crate::config::Config,
        has_secret: &impl Fn(&str) -> bool,
    ) -> Result<(), String> {
        let in_range = |value: u64, min: u64, max: u64| (min..=max).contains(&value);
        if !in_range(self.max_sessions as u64, 1, 4096)
            || !in_range(self.max_sessions_per_key as u64, 1, 256)
            || self.max_sessions_per_key > self.max_sessions
            || !in_range(self.session_ttl_seconds, 1, 86_400)
            || !in_range(self.max_concurrent_calls as u64, 1, 1024)
            || !in_range(self.max_concurrent_calls_per_key as u64, 1, 1024)
            // One key must never be able to occupy every global slot.
            || self
                .max_concurrent_calls_per_key
                .min(self.max_sessions_per_key.saturating_mul(self.max_calls_per_session))
                >= self.max_concurrent_calls
            || self.max_queued_calls > 4096
            || !in_range(self.queue_timeout_ms, 1, 60_000)
            || !in_range(self.max_calls_per_session as u64, 1, 64)
            || !in_range(u64::from(self.control_requests_per_minute), 1, 100_000)
            || !in_range(self.list_page_size as u64, 1, 200)
            || !in_range(self.call_timeout_seconds, 1, 300)
            || !in_range(self.stream_idle_seconds, 1, 300)
            || !in_range(self.write_timeout_seconds, 1, 60)
            || !in_range(self.max_request_bytes as u64, 1024, 1 << 20)
            || !in_range(self.max_response_bytes as u64, 1024, 16 << 20)
            || !in_range(self.max_event_bytes as u64, 1024, 4 << 20)
            || !in_range(self.max_stream_bytes as u64, 1024, 32 << 20)
            || self.max_event_bytes > self.max_stream_bytes
            || self.max_response_bytes > self.max_stream_bytes
            || !in_range(self.max_schema_bytes as u64, 256, 256 * 1024)
            || self.max_progress_events > 1024
            || !in_range(self.discovery_ttl_seconds, 1, 3600)
        {
            return Err("business MCP limits are out of range".into());
        }
        if self.allowed_origins.len() > 32 || !self.allowed_origins.iter().all(|o| valid_origin(o))
        {
            return Err("invalid business MCP allowed origin".into());
        }
        if self.services.is_empty() || self.services.len() > 32 {
            return Err("business MCP requires between 1 and 32 services".into());
        }
        let egress = cfg
            .egress
            .as_ref()
            .ok_or("business MCP requires an egress policy")?;
        let mut local_names = BTreeSet::new();
        for (id, service) in &self.services {
            let fail = |reason: &str| format!("business_mcp.services.{id}: {reason}");
            if !valid_name(id, 64, &[]) {
                return Err(fail("invalid service id"));
            }
            let url = service.endpoint_url().map_err(|e| fail(&e))?;
            egress.check_url(&url).map_err(|e| fail(&e))?;
            if url.scheme() == "http"
                && !(egress.allow_http && egress.allow_private && loopback(&url))
            {
                return Err(fail(
                    "plain HTTP is limited to loopback under the egress development options",
                ));
            }
            if service.credential_env.is_empty()
                || service.credential_env.contains(['=', '\0'])
                || !has_secret(&service.credential_env)
            {
                return Err(fail("missing or invalid upstream credential"));
            }
            if service.tools.is_empty() || service.tools.len() > 128 {
                return Err(fail("requires between 1 and 128 approved tools"));
            }
            let mut remote_names = BTreeSet::new();
            for (name, tool) in &service.tools {
                let fail =
                    |reason: &str| format!("business_mcp.services.{id}.tools.{name}: {reason}");
                if !valid_name(name, 64, &['.']) || !local_names.insert(name.as_str()) {
                    return Err(fail("invalid or duplicate tool name"));
                }
                if !valid_name(&tool.remote_name, 128, &['.'])
                    || !remote_names.insert(tool.remote_name.as_str())
                {
                    return Err(fail("invalid or duplicate remote tool name"));
                }
                if tool.description.is_empty()
                    || tool.description.len() > 2048
                    || tool.description.chars().any(char::is_control)
                {
                    return Err(fail("invalid description"));
                }
                schema::check_approved(&tool.input_schema, self.max_schema_bytes)
                    .map_err(|e| fail(&format!("input_schema: {e}")))?;
                if let Some(output) = &tool.output_schema {
                    schema::check_approved(output, self.max_schema_bytes)
                        .map_err(|e| fail(&format!("output_schema: {e}")))?;
                }
                if tool
                    .price_micros
                    .is_some_and(|price| price == 0 || i64::try_from(price).is_err())
                {
                    return Err(fail("price_micros must be a positive amount"));
                }
                if tool.callers.is_empty()
                    || tool.callers.iter().any(|c| !cfg.callers.contains_key(c))
                {
                    return Err(fail("callers must be a non-empty list of known callers"));
                }
                if tool
                    .teams
                    .iter()
                    .any(|team| !crate::usage_store::valid_identity_id(team))
                    || tool.members.iter().any(|member| {
                        member.split_once('/').is_none_or(|(team, member)| {
                            !crate::usage_store::valid_identity_id(team)
                                || !crate::usage_store::valid_identity_id(member)
                        })
                    })
                    || tool
                        .keys
                        .iter()
                        .any(|key| match key.strip_prefix("caller:") {
                            Some(caller) => !cfg.callers.contains_key(caller),
                            None => {
                                key.len() != 64
                                    || !key
                                        .bytes()
                                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                            }
                        })
                {
                    return Err(fail("invalid team, member or key scope"));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../examples/business-mcp.toml");

    fn example() -> crate::config::Config {
        toml::from_str(EXAMPLE).unwrap()
    }

    #[test]
    fn deployed_example_validates() {
        let cfg = example();
        assert!(cfg.validate(|_| true).is_ok());
        assert!(cfg.business_mcp.is_some());
    }

    #[test]
    fn unknown_fields_and_missing_secrets_are_rejected() {
        let bad = EXAMPLE.replacen("[business_mcp]", "[business_mcp]\nunexpected = 1", 1);
        assert!(toml::from_str::<crate::config::Config>(&bad).is_err());
        assert!(example().validate(|_| false).is_err());
    }

    #[test]
    fn scopes_default_to_deny_and_intersect() {
        let cfg = example();
        let mut tool = cfg.business_mcp.unwrap().services["crm"].tools["crm_lookup"].clone();
        let who = |caller, team, member, key| Principal {
            caller,
            team,
            member,
            key,
        };
        tool.callers = ["analyst".to_owned()].into();
        tool.teams.clear();
        tool.members.clear();
        tool.keys.clear();
        assert!(tool.permits(&who("analyst", None, None, "k")));
        assert!(!tool.permits(&who("other", None, None, "k")));
        tool.callers.clear();
        assert!(!tool.permits(&who("analyst", None, None, "k")));
        tool.callers = ["analyst".to_owned()].into();
        tool.teams = ["ops".to_owned()].into();
        assert!(!tool.permits(&who("analyst", None, None, "k")));
        assert!(tool.permits(&who("analyst", Some("ops"), None, "k")));
        tool.members = ["ops/alice".to_owned()].into();
        assert!(!tool.permits(&who("analyst", Some("ops"), Some("bob"), "k")));
        assert!(tool.permits(&who("analyst", Some("ops"), Some("alice"), "k")));
        tool.keys = ["caller:analyst".to_owned()].into();
        assert!(!tool.permits(&who("analyst", Some("ops"), Some("alice"), "other")));
        assert!(tool.permits(&who(
            "analyst",
            Some("ops"),
            Some("alice"),
            "caller:analyst"
        )));
    }

    #[test]
    fn rejects_unsafe_endpoints_names_and_scopes() {
        let mutate = |from: &str, to: &str| {
            let text = EXAMPLE.replacen(from, to, 1);
            assert_ne!(text, EXAMPLE, "fixture drifted: {from}");
            toml::from_str::<crate::config::Config>(&text)
                .unwrap()
                .validate(|_| true)
        };
        assert!(mutate("https://crm.example.com/mcp", "http://crm.example.com/mcp").is_err());
        assert!(
            mutate(
                "https://crm.example.com/mcp",
                "https://crm.example.com/mcp?x=1"
            )
            .is_err()
        );
        assert!(
            mutate(
                "https://crm.example.com/mcp",
                "https://other.example.com/mcp"
            )
            .is_err()
        );
        assert!(mutate("callers = [\"analyst\"]", "callers = []").is_err());
        assert!(mutate("callers = [\"analyst\"]", "callers = [\"ghost\"]").is_err());
        assert!(mutate("[business_mcp]", "[business_mcp]\nmax_event_bytes = 10").is_err());
        assert!(mutate("price_micros = 5000", "price_micros = 0").is_err());
        // A single key's reachable concurrency must stay below the global cap.
        assert!(
            mutate(
                "[business_mcp]",
                "[business_mcp]\nmax_concurrent_calls = 4\nmax_concurrent_calls_per_key = 4"
            )
            .is_err()
        );
        assert!(
            mutate(
                "[business_mcp]",
                "[business_mcp]\nmax_concurrent_calls = 4\nmax_concurrent_calls_per_key = 3"
            )
            .is_ok()
        );
        assert!(mutate("[business_mcp]", "[business_mcp]\nmax_concurrent_calls = 4\nmax_sessions_per_key = 1\nmax_calls_per_session = 4").is_err());
    }

    #[test]
    fn generation_changes_with_scopes() {
        let a = example().business_mcp.unwrap();
        let mut b = a.clone();
        assert_eq!(a.generation(), b.generation());
        b.services
            .get_mut("crm")
            .unwrap()
            .tools
            .get_mut("crm_lookup")
            .unwrap()
            .teams
            .insert("ops".into());
        assert_ne!(a.generation(), b.generation());
    }
}
