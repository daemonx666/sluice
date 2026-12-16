use crate::{
    capabilities::{Profile, Protocol},
    credential::AccountSpec,
    probe::ProbeConfig,
    traffic::TrafficConfig,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::num::NonZeroU16;
use url::Url;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub management: Option<crate::admin_http::ManagementConfig>,
    #[serde(default)]
    pub portal_announcements: Vec<crate::portal_http::Announcement>,
    #[serde(default)]
    pub portal_announcement_embed_origins: std::collections::BTreeSet<String>,
    pub oidc: Option<crate::oidc::Config>,
    pub local_auth: Option<crate::local_auth::Config>,
    pub relay: Option<crate::relay::Config>,
    pub usage: Option<crate::usage_store::UsageConfig>,
    #[serde(default, alias = "request_policy")]
    pub chat_request_policy: BTreeMap<String, crate::chat_request_policy::Policy>,
    #[serde(default)]
    pub provider_bill_feeds: BTreeMap<String, crate::provider_bill_feeds::FeedSpec>,
    pub response_store: Option<crate::response_store::ResponseStoreConfig>,
    pub response_cache: Option<crate::response_cache::Config>,
    pub media_jobs: Option<crate::media_jobs_store::JobConfig>,
    pub gemini_cache: Option<crate::response_store::ResponseStoreConfig>,
    pub distributed_traffic: Option<crate::distributed_traffic::DistributedConfig>,
    pub egress: Option<crate::egress::Config>,
    pub business_mcp: Option<crate::business_mcp::Config>,
    pub telemetry: Option<crate::telemetry::Config>,
    #[serde(default)]
    pub extensions: bool,
    #[serde(default)]
    pub deployments: BTreeMap<String, crate::deployment_http::DeploymentTarget>,
    pub deployment_jobs: Option<crate::deployment_jobs::JobConfig>,
    pub stripe: Option<crate::stripe::StripeConfig>,
    #[serde(default)]
    pub traffic: TrafficConfig,
    #[serde(default)]
    pub network: crate::network::NetworkConfig,
    #[serde(default)]
    pub probe_templates: BTreeMap<String, ProbeConfig>,
    pub models: BTreeMap<String, Vec<Target>>,
    #[serde(default)]
    pub routing_strategies: BTreeMap<String, crate::routing_policy::Strategy>,
    pub upstreams: BTreeMap<String, Upstream>,
    #[serde(default)]
    pub callers: BTreeMap<String, Caller>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub upstream: String,
    pub model: String,
    #[serde(default)]
    pub priority: Option<u16>,
    #[serde(default = "default_weight")]
    pub weight: NonZeroU16,
    #[serde(default)]
    pub context_group: Option<String>,
    #[serde(default)]
    pub convert_from: Option<Protocol>,
    #[serde(default)]
    pub convert_to: Option<Protocol>,
    #[serde(default)]
    pub canary: Option<Canary>,
}

impl Target {
    pub fn conversion_destination(&self) -> Option<Protocol> {
        self.convert_to.or(match self.convert_from {
            Some(Protocol::ChatCompletions) => Some(Protocol::Responses),
            Some(Protocol::Responses) => Some(Protocol::ChatCompletions),
            _ => None,
        })
    }
}

#[derive(Clone, Deserialize, serde::Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Canary {
    pub percent: u8,
    #[serde(default)]
    pub teams: BTreeSet<String>,
    #[serde(default)]
    pub keys: BTreeSet<String>,
}

fn default_weight() -> NonZeroU16 {
    NonZeroU16::new(1).unwrap()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upstream {
    pub base_url: String,
    pub accounts: BTreeMap<String, AccountSpec>,
    #[serde(default)]
    pub credential_generations: BTreeMap<String, String>,
    pub probe: Option<ProbeConfig>,
    pub probe_template: Option<String>,
    #[serde(default)]
    pub video_provider: crate::media_jobs::VideoProvider,
    #[serde(default)]
    pub models: BTreeMap<String, Profile>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Caller {
    pub key_env: String,
    pub models: Vec<String>,
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.trim() == value && !value.chars().any(char::is_control)
}

fn valid_env_name(value: &str) -> bool {
    !value.is_empty() && !value.contains(['=', '\0'])
}

impl Config {
    pub fn same_outside_accounts_and_models(&self, other: &Self) -> bool {
        self.same_outside_accounts_and_catalog(other) && self.callers == other.callers
    }

    pub fn same_outside_accounts_and_catalog(&self, other: &Self) -> bool {
        self.listen == other.listen
            && self.management == other.management
            && self.portal_announcements == other.portal_announcements
            && self.portal_announcement_embed_origins == other.portal_announcement_embed_origins
            && self.oidc == other.oidc
            && self.local_auth == other.local_auth
            && self.relay == other.relay
            && self.usage == other.usage
            && self.chat_request_policy == other.chat_request_policy
            && self.provider_bill_feeds == other.provider_bill_feeds
            && self.response_store == other.response_store
            && self.response_cache == other.response_cache
            && self.media_jobs == other.media_jobs
            && self.gemini_cache == other.gemini_cache
            && self.distributed_traffic == other.distributed_traffic
            && self.egress == other.egress
            && self.business_mcp == other.business_mcp
            && self.telemetry == other.telemetry
            && self.extensions == other.extensions
            && self.deployments == other.deployments
            && self.deployment_jobs == other.deployment_jobs
            && self.stripe == other.stripe
            && self.traffic == other.traffic
            && self.network == other.network
            && self.probe_templates == other.probe_templates
            && self.callers.len() == other.callers.len()
            && self.callers.iter().all(|(name, caller)| {
                other
                    .callers
                    .get(name)
                    .is_some_and(|other| caller.key_env == other.key_env)
            })
            && self.upstreams.len() == other.upstreams.len()
            && self.upstreams.iter().all(|(name, a)| {
                other.upstreams.get(name).is_some_and(|b| {
                    a.base_url == b.base_url
                        && a.probe == b.probe
                        && a.video_provider == b.video_provider
                })
            })
    }

    pub fn resolve_probe_templates(&mut self) -> Result<(), String> {
        for (name, probe) in &self.probe_templates {
            if !valid_id(name) {
                return Err("invalid probe template name".into());
            }
            probe.validate()?;
        }
        for (name, upstream) in &mut self.upstreams {
            if let Some(template) = upstream.probe_template.take() {
                if upstream.probe.is_some() {
                    return Err(format!(
                        "upstreams.{name} must choose either probe or probe_template"
                    ));
                }
                upstream.probe = Some(
                    self.probe_templates
                        .get(&template)
                        .cloned()
                        .ok_or_else(|| format!("unknown probe template for upstreams.{name}"))?,
                );
            }
        }
        Ok(())
    }

    pub fn validate(&self, has_secret: impl Fn(&str) -> bool) -> Result<(), String> {
        if self
            .routing_strategies
            .keys()
            .any(|alias| !self.models.contains_key(alias))
        {
            return Err("routing strategy requires a known alias".into());
        }
        if let Some(telemetry) = &self.telemetry {
            telemetry.validate(&has_secret)?;
        }
        self.traffic.validate(self)?;
        self.network.validate(self)?;
        crate::portal_http::Announcement::validate_all(&self.portal_announcements, |caller| {
            self.callers.contains_key(caller)
        })?;
        crate::portal_http::validate_embed_origins(&self.portal_announcement_embed_origins)?;
        for (alias, policy) in &self.chat_request_policy {
            if !self.models.contains_key(alias) {
                return Err("chat request policy requires a known alias".into());
            }
            policy.validate()?;
        }
        if let Some(jobs) = &self.deployment_jobs {
            jobs.validate()?;
            if self.management.is_none() || self.deployments.is_empty() {
                return Err("deployment jobs require management and deployment targets".into());
            }
            if jobs.shared_postgres
                && !self
                    .usage
                    .as_ref()
                    .is_some_and(|usage| usage.postgres_enabled())
            {
                return Err("shared deployment jobs require PostgreSQL usage".into());
            }
            if !jobs.shared_postgres
                && (self.usage.as_ref().is_some_and(|db| db.path == jobs.path)
                    || self
                        .response_store
                        .as_ref()
                        .is_some_and(|db| db.path == jobs.path)
                    || self
                        .gemini_cache
                        .as_ref()
                        .is_some_and(|db| db.path == jobs.path)
                    || self
                        .media_jobs
                        .as_ref()
                        .is_some_and(|db| db.path == jobs.path))
            {
                return Err("deployment jobs require a separate SQLite file".into());
            }
        }
        if let Some(distributed) = &self.distributed_traffic {
            distributed.validate()?;
            if !has_secret(&distributed.url_env) {
                return Err("missing distributed traffic Redis URL".into());
            }
        }
        if self.extensions
            && (self.egress.is_none() || self.usage.is_none() || self.management.is_none())
        {
            return Err("extensions require egress, usage storage and management".into());
        }
        if !self.deployments.is_empty() {
            let egress = self
                .egress
                .as_ref()
                .ok_or("model deployments require upstream egress controls")?;
            if self.management.is_none() {
                return Err("model deployments require management".into());
            }
            for (id, target) in &self.deployments {
                if !valid_id(id)
                    || id.len() > 128
                    || !id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
                {
                    return Err("invalid model deployment identifier".into());
                }
                target
                    .validate(&has_secret)
                    .map_err(|error| format!("model deployment {id}: {error}"))?;
                egress
                    .check_url(&target.base_url()?)
                    .map_err(|error| format!("model deployment {id}: {error}"))?;
            }
        }
        if let Some(business) = &self.business_mcp {
            business.validate(self, &has_secret)?;
        }
        if let Some(egress) = &self.egress {
            egress.validate()?;
            if egress
                .proxy_env
                .as_deref()
                .is_some_and(|name| !has_secret(name))
            {
                return Err("missing upstream egress proxy URL".into());
            }
        }
        if let Some(stripe) = &self.stripe {
            stripe.validate(&has_secret)?;
            let usd_wallet = self.usage.as_ref().is_some_and(|usage| {
                usage.wallet.is_some()
                    && usage
                        .pricing
                        .as_ref()
                        .is_some_and(|pricing| pricing.currency == "USD")
            });
            if !usd_wallet {
                return Err("Stripe Checkout requires a USD wallet".into());
            }
            if let Some(egress) = &self.egress {
                egress
                    .check_url(&stripe.endpoint()?)
                    .map_err(|error| format!("Stripe Checkout endpoint: {error}"))?;
            }
        }
        if let Some(management) = &self.management {
            management.validate(&has_secret)?;
            if let Some(oauth) = &management.mcp_oauth {
                let egress = self
                    .egress
                    .as_ref()
                    .ok_or("management MCP OAuth requires an egress policy")?;
                let endpoint = reqwest::Url::parse(&oauth.introspection_url)
                    .map_err(|_| "invalid MCP token introspection URL")?;
                egress.check_url(&endpoint)?;
            }
            if management.identity
                && self.usage.as_ref().is_none_or(|usage| {
                    self.distributed_traffic.is_some() && !usage.shared_authority()
                })
            {
                return Err("team identity management requires a single usage authority".into());
            }
        }
        if !self.provider_bill_feeds.is_empty() {
            let egress = self
                .egress
                .as_ref()
                .ok_or("provider bill feeds require configured egress")?;
            if self.usage.is_none() || self.provider_bill_feeds.len() > 32 {
                return Err(
                    "provider bill feeds require usage storage and at most 32 sources".into(),
                );
            }
            for (id, feed) in &self.provider_bill_feeds {
                feed.validate(id, &has_secret, egress)?;
            }
        }
        if let Some(local) = &self.local_auth {
            if self.usage.is_none() || !self.management.as_ref().is_some_and(|admin| admin.identity)
            {
                return Err(
                    "local authentication requires usage and team identity management".into(),
                );
            }
            local.validate(&has_secret)?;
        }
        if let Some(relay) = &self.relay {
            if self.usage.is_none() || !self.management.as_ref().is_some_and(|admin| admin.identity)
            {
                return Err("relay requires usage and team identity management".into());
            }
            // Relay users spend from a prepaid wallet priced in one currency.
            if self
                .usage
                .as_ref()
                .is_none_or(|usage| usage.wallet.is_none() || usage.pricing.is_none())
            {
                return Err("relay requires a usage wallet and pricing".into());
            }
            // Relay callers are `u_…`; keep the namespaces apart.
            if self
                .callers
                .keys()
                .any(|name| name.starts_with(crate::relay::directory::CALLER_PREFIX))
            {
                return Err("caller IDs starting with u_ are reserved for relay users".into());
            }
            relay.validate(&has_secret)?;
        } else if self
            .usage
            .as_ref()
            .and_then(|usage| usage.wallet.as_ref())
            .is_some_and(|wallet| wallet.callers.is_empty())
        {
            return Err("invalid wallet callers".into());
        }
        if let Some(oidc) = &self.oidc {
            let egress = self
                .egress
                .as_ref()
                .ok_or("OIDC requires configured egress")?;
            if !self.management.as_ref().is_some_and(|admin| admin.identity) {
                return Err("OIDC requires team identity management".into());
            }
            oidc.validate(&has_secret)?;
            let issuer = Url::parse(&oidc.issuer).map_err(|_| "invalid OIDC issuer")?;
            egress
                .check_url(&issuer)
                .map_err(|_| "OIDC issuer denied by egress")?;
        }
        if let Some(cache) = &self.response_cache {
            cache.validate(&self.callers)?;
        }
        if let Some(usage) = &self.usage {
            usage.validate()?;
            if usage.shared_authority() && self.distributed_traffic.is_none() {
                return Err("shared usage requires Redis coordination".into());
            }
            if usage
                .postgres_url_env
                .as_deref()
                .is_some_and(|key| !has_secret(key))
            {
                return Err("missing PostgreSQL usage URL environment variable".into());
            }
            if let Some(pricing) = &usage.pricing {
                pricing.validate_sale_routes(&self.models)?;
            }
            if usage.referrals.is_some() && self.stripe.is_none() {
                return Err("referrals require Stripe Checkout".into());
            }
            if let Some(subscriptions) = &usage.subscriptions {
                for plan in subscriptions.plans.values() {
                    if plan
                        .model_aliases
                        .iter()
                        .any(|alias| !self.models.contains_key(alias))
                    {
                        return Err("subscription plan references an unknown model alias".into());
                    }
                }
            }
            if let Some(budget) = &usage.budget {
                let pricing = usage
                    .pricing
                    .as_ref()
                    .expect("validated budget has pricing");
                for caller in budget.callers.keys() {
                    let Some(config) = self.callers.get(caller) else {
                        return Err(format!("unknown budget caller {caller}"));
                    };
                    if config
                        .models
                        .iter()
                        .any(|alias| !pricing.sales.contains_key(alias))
                    {
                        return Err(format!(
                            "budget caller {caller} lacks a price for an allowed alias"
                        ));
                    }
                }
                if budget
                    .admin_key_env
                    .as_deref()
                    .is_some_and(|key| !valid_env_name(key) || !has_secret(key))
                {
                    return Err("invalid budget administrator credential reference".into());
                }
            }
        }
        let shared_resources = self
            .response_store
            .as_ref()
            .is_some_and(|store| store.shared_postgres)
            || self
                .gemini_cache
                .as_ref()
                .is_some_and(|cache| cache.shared_postgres)
            || self
                .media_jobs
                .as_ref()
                .is_some_and(|jobs| jobs.shared_postgres);
        if shared_resources
            && !self
                .usage
                .as_ref()
                .is_some_and(crate::usage_store::UsageConfig::postgres_enabled)
        {
            return Err("shared resources require PostgreSQL usage".into());
        }
        if let Some(store) = &self.response_store {
            store.validate()?;
        }
        if let Some(cache) = &self.gemini_cache {
            cache.validate()?;
            if !cache.shared_postgres
                && (self.usage.as_ref().is_some_and(|u| u.path == cache.path)
                    || self
                        .response_store
                        .as_ref()
                        .is_some_and(|r| r.path == cache.path)
                    || self
                        .media_jobs
                        .as_ref()
                        .is_some_and(|j| j.path == cache.path))
            {
                return Err("Gemini cache requires a separate SQLite file".into());
            }
        }
        if let Some(jobs) = &self.media_jobs {
            jobs.validate()?;
            if jobs.shared_postgres
                && jobs
                    .artifact_download
                    .as_ref()
                    .is_some_and(|download| download.retention.is_some())
            {
                return Err("shared media jobs do not support local artifact retention".into());
            }
            if !jobs.shared_postgres
                && (self.usage.as_ref().is_some_and(|u| u.path == jobs.path)
                    || self
                        .response_store
                        .as_ref()
                        .is_some_and(|r| r.path == jobs.path))
            {
                return Err("media jobs require a separate SQLite file".into());
            }
        }
        if self.models.is_empty() || self.upstreams.is_empty() {
            return Err("models and upstreams must both have entries".into());
        }
        for (name, upstream) in &self.upstreams {
            let url = Url::parse(&upstream.base_url)
                .map_err(|_| format!("upstreams.{name}.base_url is invalid"))?;
            if !valid_id(name)
                || !matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(format!("invalid upstream name or base_url for '{name}'"));
            }
            if let Some(egress) = &self.egress {
                egress
                    .check_url(&url)
                    .map_err(|error| format!("upstreams.{name}.base_url: {error}"))?;
            }
            for (model, profile) in &upstream.models {
                if model.trim().is_empty() {
                    return Err(format!("empty model in upstreams.{name}.models"));
                }
                profile.validate().map_err(|error| {
                    format!("invalid profile in upstreams.{name}.models.{model}: {error}")
                })?;
            }
            if upstream.accounts.is_empty() {
                return Err(format!("upstreams.{name}.accounts is empty"));
            }
            if let Some(probe) = &upstream.probe {
                probe
                    .validate()
                    .map_err(|e| format!("upstreams.{name}.probe: {e}"))?;
                if probe.shared && self.distributed_traffic.is_none() {
                    return Err(format!(
                        "shared probe requires distributed traffic for upstreams.{name}"
                    ));
                }
                if probe.shared
                    && upstream.accounts.iter().any(|(id, spec)| {
                        spec.enabled() && !upstream.credential_generations.contains_key(id)
                    })
                {
                    return Err(format!(
                        "shared probe requires generations for all enabled accounts in upstreams.{name}"
                    ));
                }
            }
            for (account, generation) in &upstream.credential_generations {
                if !upstream.accounts.contains_key(account)
                    || generation.is_empty()
                    || generation.len() > 64
                    || !generation
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                {
                    return Err(format!("invalid credential generation in upstreams.{name}"));
                }
            }
            for (account, spec) in &upstream.accounts {
                if !valid_id(account) {
                    return Err(format!("invalid account ID in upstreams.{name}"));
                }
                spec.validate(&has_secret).map_err(|_| {
                    format!("missing or invalid credential for upstreams.{name}.accounts.{account}")
                })?;
                if let (Some(egress), Some(endpoint)) = (&self.egress, spec.token_endpoint()) {
                    let field = format!("upstreams.{name}.accounts.{account}.token_url");
                    let url = Url::parse(endpoint).map_err(|_| format!("{field} is invalid"))?;
                    egress
                        .check_url(&url)
                        .map_err(|error| format!("{field}: {error}"))?;
                }
            }
        }
        for (alias, targets) in &self.models {
            if !valid_id(alias) || targets.is_empty() {
                return Err(format!("invalid or empty model alias '{alias}'"));
            }
            if targets.iter().all(|target| target.canary.is_some()) {
                return Err(format!("models.{alias} requires a non-canary target"));
            }
            let mut seen = BTreeSet::new();
            let mut profiled = None;
            for target in targets {
                if let Some(canary) = &target.canary
                    && (canary.percent > 100
                        || canary
                            .teams
                            .iter()
                            .any(|team| !crate::usage_store::valid_identity_id(team))
                        || canary.keys.iter().any(|key| {
                            if let Some(caller) = key.strip_prefix("caller:") {
                                !self.callers.contains_key(caller)
                            } else {
                                key.len() != 64
                                    || !key
                                        .bytes()
                                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                            }
                        }))
                {
                    return Err(format!("invalid canary in models.{alias}"));
                }
                if !self.upstreams.contains_key(&target.upstream)
                    || target.model.trim().is_empty()
                    || !seen.insert((
                        &target.upstream,
                        &target.model,
                        target.convert_from,
                        target.conversion_destination(),
                    ))
                {
                    return Err(format!(
                        "unknown, empty or duplicate target in models.{alias}"
                    ));
                }
                if target
                    .context_group
                    .as_deref()
                    .is_some_and(|group| !valid_id(group))
                {
                    return Err(format!("invalid context_group in models.{alias}"));
                }
                let upstream = &self.upstreams[&target.upstream];
                if let Some(source) = target.convert_from {
                    let public = |protocol| {
                        matches!(
                            protocol,
                            Protocol::ChatCompletions
                                | Protocol::Responses
                                | Protocol::Messages
                                | Protocol::Gemini
                        )
                    };
                    let required = match target.convert_to {
                        Some(destination)
                            if public(source) && public(destination) && source != destination =>
                        {
                            destination
                        }
                        None if source == Protocol::ChatCompletions => Protocol::Responses,
                        None if source == Protocol::Responses => Protocol::ChatCompletions,
                        _ => return Err(format!("unsupported conversion in models.{alias}")),
                    };
                    if !upstream
                        .models
                        .get(&target.model)
                        .is_some_and(|profile| profile.protocols.contains(&required))
                    {
                        return Err(format!(
                            "conversion requires a declared destination protocol in models.{alias}"
                        ));
                    }
                } else if target.convert_to.is_some() {
                    return Err(format!(
                        "convert_to requires convert_from in models.{alias}"
                    ));
                }
                let has_profiles = !upstream.models.is_empty();
                if has_profiles && !upstream.models.contains_key(&target.model) {
                    return Err(format!("undeclared model in models.{alias}"));
                }
                if profiled.is_some_and(|value| value != has_profiles) {
                    return Err(format!(
                        "mixed profiled and legacy upstreams in models.{alias}"
                    ));
                }
                profiled = Some(has_profiles);
            }
        }
        for (name, caller) in &self.callers {
            if !valid_id(name) || !valid_env_name(&caller.key_env) || !has_secret(&caller.key_env) {
                return Err(format!("missing or invalid credential for callers.{name}"));
            }
            let mut seen = BTreeSet::new();
            if caller.models.is_empty()
                || caller
                    .models
                    .iter()
                    .any(|model| !self.models.contains_key(model) || !seen.insert(model))
            {
                return Err(format!(
                    "empty, unknown or duplicate model permission for callers.{name}"
                ));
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
    fn probe_templates_resolve_shared_settings_and_reject_ambiguous_references() {
        let mut config: Config =
            toml::from_str(include_str!("../examples/probe-templates.toml")).unwrap();
        config.resolve_probe_templates().unwrap();
        config.validate(|_| true).unwrap();
        let primary = config.upstreams["primary"].probe.as_ref().unwrap();
        assert!(config.upstreams["secondary"].probe.as_ref() == Some(primary));
        assert_eq!(
            primary.quota_remaining_pointer.as_deref(),
            Some("/account/remaining")
        );

        let referenced = config.upstreams.get_mut("primary").unwrap();
        referenced.probe_template = Some("provider".into());
        assert!(config.resolve_probe_templates().is_err());
        let referenced = config.upstreams.get_mut("primary").unwrap();
        referenced.probe = None;
        referenced.probe_template = Some("missing".into());
        assert!(config.resolve_probe_templates().is_err());
    }

    #[test]
    fn routing_strategy_rejects_unknown_alias_and_strategy() {
        let mut config = sample();
        config
            .routing_strategies
            .insert("missing".into(), crate::routing_policy::Strategy::Latency);
        assert!(config.validate(|_| true).is_err());
        let source = format!(
            "{}\n[routing_strategies]\nteam-chat = \"unknown\"\n",
            include_str!("../sluice.example.toml")
        );
        assert!(toml::from_str::<Config>(&source).is_err());
    }

    #[test]
    fn relay_example_validates() {
        let config: Config = toml::from_str(include_str!("../examples/relay.toml")).unwrap();
        config.validate(|_| true).unwrap();
        assert!(config.relay.is_some() && config.local_auth.is_some());
        assert!(
            config
                .validate(|key| key != "SLUICE_RELAY_KEYRING")
                .is_err()
        );
    }

    #[test]
    fn relay_reserves_the_user_prefix_and_requires_a_priced_wallet() {
        const RELAY: &str = r#"
[management]
identity = true
[management.admins.ops]
role = "operator"
key_env = "RELAY_TEST_ADMIN"
[usage]
path = "/var/lib/sluice/usage.sqlite"
[usage.pricing]
currency = "USD"
[usage.pricing.sales.team-chat]
version = "v1"
tiers = [{ min_input_tokens = 0, input_micros_per_million = 1, output_micros_per_million = 1 }]
[usage.wallet]
"#;
        const SECTION: &str =
            "[relay]\nkeyring_env = \"RELAY_TEST_KEYRING\"\nactive_key_id = \"k\"\n";
        let parse = |text: String| -> Config { toml::from_str(&text).unwrap() };
        let example = include_str!("../sluice.example.toml");
        parse(format!("{example}{RELAY}{SECTION}"))
            .validate(|_| true)
            .unwrap();
        // Without the relay, a wallet still needs configured callers.
        assert_eq!(
            parse(format!("{example}{RELAY}")).validate(|_| true),
            Err("invalid wallet callers".into())
        );
        let unpriced = RELAY.replace("[usage.wallet]\n", "");
        assert_eq!(
            parse(format!("{example}{unpriced}{SECTION}")).validate(|_| true),
            Err("relay requires a usage wallet and pricing".into())
        );
        let mut clash = parse(format!("{example}{RELAY}{SECTION}"));
        let caller = clash.callers.remove("team-a").unwrap();
        clash.callers.insert("u_team".into(), caller);
        assert_eq!(
            clash.validate(|_| true),
            Err("caller IDs starting with u_ are reserved for relay users".into())
        );
    }

    #[test]
    fn example_resolves_its_account_and_model() {
        assert!(
            sample()
                .validate(|key| matches!(key, "SLUICE_PRIMARY_KEY" | "SLUICE_CALLER_KEY"))
                .is_ok()
        );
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
    fn caller_permissions_are_validated_and_legacy_config_is_allowed() {
        let mut config = sample();
        config
            .callers
            .get_mut("team-a")
            .unwrap()
            .models
            .push("missing".into());
        assert!(
            config
                .validate(|_| true)
                .unwrap_err()
                .contains("callers.team-a")
        );
        config.callers.clear();
        assert!(config.validate(|_| true).is_ok());
    }

    #[test]
    fn validates_profiles_and_target_defaults() {
        let mut config = sample();
        let target = &config.models["team-chat"][0];
        assert_eq!(target.priority, None);
        assert_eq!(target.weight.get(), 1);
        assert_eq!(target.context_group, None);
        config
            .upstreams
            .get_mut("primary")
            .unwrap()
            .models
            .insert("other".into(), Profile::default());
        assert!(
            config
                .validate(|_| true)
                .unwrap_err()
                .contains("undeclared model")
        );
        let upstream = config.upstreams.get_mut("primary").unwrap();
        upstream
            .models
            .insert("example-chat".into(), Profile::default());
        assert!(config.validate(|_| true).is_ok());
        config
            .upstreams
            .get_mut("primary")
            .unwrap()
            .models
            .get_mut("example-chat")
            .unwrap()
            .inputs
            .clear();
        assert!(
            config
                .validate(|_| true)
                .unwrap_err()
                .contains("invalid profile")
        );
    }

    #[test]
    fn weighted_example_validates_and_partial_capability_migrations_fail() {
        let mut config: Config =
            toml::from_str(include_str!("../examples/model-routing.toml")).unwrap();
        assert!(config.validate(|_| true).is_ok());
        config.upstreams.get_mut("primary").unwrap().models.clear();
        assert!(
            config
                .validate(|_| true)
                .unwrap_err()
                .contains("mixed profiled and legacy")
        );
    }

    #[test]
    fn lifecycle_example_needs_only_enabled_account_secrets() {
        let config: Config =
            toml::from_str(include_str!("../examples/account-lifecycle.toml")).unwrap();
        assert!(
            config
                .validate(|key| matches!(key, "SLUICE_PRIMARY_KEY" | "SLUICE_CALLER_KEY"))
                .is_ok()
        );
    }

    #[test]
    fn public_conversion_example_requires_declared_explicit_destination() {
        let config: Config =
            toml::from_str(include_str!("../examples/public-conversion.toml")).unwrap();
        assert!(config.validate(|_| true).is_ok());
        let mut unsupported: Config =
            toml::from_str(include_str!("../examples/public-conversion.toml")).unwrap();
        unsupported.models.get_mut("messages-via-gemini").unwrap()[0].convert_to = None;
        assert!(unsupported.validate(|_| true).is_err());
        let mut mismatched: Config =
            toml::from_str(include_str!("../examples/public-conversion.toml")).unwrap();
        mismatched.models.get_mut("messages-via-gemini").unwrap()[0].convert_to =
            Some(Protocol::ChatCompletions);
        assert!(mismatched.validate(|_| true).is_err());
    }

    #[test]
    fn local_auth_example_requires_identity_store_and_keyring() {
        let parse =
            || -> Config { toml::from_str(include_str!("../examples/local-auth.toml")).unwrap() };
        assert!(parse().validate(|_| true).is_ok());
        assert!(
            parse()
                .validate(|key| key != "SLUICE_LOCAL_AUTH_KEYRING")
                .is_err()
        );
        let mut no_identity = parse();
        no_identity.management = None;
        assert!(no_identity.validate(|_| true).is_err());
        let mut no_usage = parse();
        no_usage.usage = None;
        assert!(no_usage.validate(|_| true).is_err());
        let mut plain_http = parse();
        let local = plain_http.local_auth.as_mut().unwrap();
        local.origin = "http://gateway.example.com".into();
        assert!(plain_http.validate(|_| true).is_err());
    }

    #[test]
    fn physical_target_can_have_distinct_entry_protocols_but_not_duplicate_directions() {
        let text = r#"
listen = "127.0.0.1:3000"
[models]
multi = [{ upstream = "provider", model = "m" }, { upstream = "provider", model = "m", convert_from = "chat_completions", convert_to = "messages" }, { upstream = "provider", model = "m", convert_from = "responses", convert_to = "messages" }]
[upstreams.provider]
base_url = "https://example.test/v1"
accounts = { a = "KEY" }
[upstreams.provider.models.m]
protocols = ["messages", "responses"]
inputs = ["text"]
[callers.team]
key_env = "CALLER"
models = ["multi"]
"#;
        let config: Config = toml::from_str(text).unwrap();
        assert!(config.validate(|_| true).is_ok());
        let duplicate = text.replace(
            "{ upstream = \"provider\", model = \"m\", convert_from = \"responses\", convert_to = \"messages\" }",
            "{ upstream = \"provider\", model = \"m\", convert_from = \"chat_completions\", convert_to = \"messages\" }",
        );
        let config: Config = toml::from_str(&duplicate).unwrap();
        assert!(config.validate(|_| true).is_err());
        let duplicate_default = text.replace(
            "{ upstream = \"provider\", model = \"m\", convert_from = \"chat_completions\", convert_to = \"messages\" }",
            "{ upstream = \"provider\", model = \"m\", convert_from = \"chat_completions\" }, { upstream = \"provider\", model = \"m\", convert_from = \"chat_completions\", convert_to = \"responses\" }",
        );
        let config: Config = toml::from_str(&duplicate_default).unwrap();
        assert!(config.validate(|_| true).is_err());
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
