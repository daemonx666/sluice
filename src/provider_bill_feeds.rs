mod anthropic;
mod openai;

use crate::{egress, gateway::Gateway, usage_store::ProviderBillInput};
use reqwest::{
    Url,
    header::{AUTHORIZATION, HeaderValue},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior, timeout_at},
};

const MAX_BODY: usize = 1024 * 1024;
const MAX_BILLS: usize = 32;
const TIMEOUT: Duration = Duration::from_secs(30);
fn default_interval() -> u64 {
    300
}
fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && s != "."
        && s != ".."
}
fn valid_upstream(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.trim() == s && !s.chars().any(char::is_control)
}
fn env_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .enumerate()
            .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
}
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FeedSpec {
    pub url: String,
    pub upstream: String,
    #[serde(default)]
    pub token_env: Option<String>,
    anthropic_cost: Option<anthropic::Spec>,
    openai_cost: Option<openai::Spec>,
    #[serde(default = "default_interval")]
    pub interval_seconds: u64,
}
fn timestamp(value: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(value, &Rfc3339).ok()
}

fn daily_window(start: &str, end: &str) -> Option<(OffsetDateTime, OffsetDateTime)> {
    let start = timestamp(start)?;
    let end = timestamp(end)?;
    let midnight = |value: OffsetDateTime| {
        value.offset() == UtcOffset::UTC
            && value.unix_timestamp() % 86_400 == 0
            && value.nanosecond() == 0
    };
    (midnight(start) && midnight(end) && end > start && (end - start).whole_days() <= 31)
        .then_some((start, end))
}

fn cost_endpoint(url: &Url, official_host: &str, path: &str) -> bool {
    let official = url.scheme() == "https"
        && url.host_str() == Some(official_host)
        && url.port_or_known_default() == Some(443);
    let loopback = url.scheme() == "http"
        && match url.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
    (official || loopback)
        && url.path() == path
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
}

impl FeedSpec {
    fn validate_report(&self, url: &Url) -> Result<(), String> {
        if self.anthropic_cost.is_some() && self.openai_cost.is_some() {
            return Err("choose one provider cost report per feed".into());
        }
        if (self.anthropic_cost.is_some() || self.openai_cost.is_some()) && self.token_env.is_none()
        {
            return Err("provider cost feed requires an organization credential".into());
        }
        if let Some(analytics) = &self.anthropic_cost {
            analytics.validate(url)?;
        }
        if let Some(analytics) = &self.openai_cost {
            analytics.validate(url)?;
        }
        Ok(())
    }

    pub fn validate(
        &self,
        id: &str,
        has_secret: &impl Fn(&str) -> bool,
        egress: &egress::Config,
    ) -> Result<(), String> {
        if !valid_name(id)
            || !valid_upstream(&self.upstream)
            || !(1..=86400).contains(&self.interval_seconds)
        {
            return Err("invalid provider bill feed".into());
        }
        if self
            .token_env
            .as_ref()
            .is_some_and(|s| !env_name(s) || !has_secret(s))
        {
            return Err("invalid provider bill feed credential".into());
        }
        let url = Url::parse(&self.url).map_err(|_| "invalid provider bill feed URL".to_owned())?;
        self.validate_report(&url)?;
        if (self.anthropic_cost.is_some() || self.openai_cost.is_some())
            && url.scheme() == "http"
            && egress.proxy_env.is_some()
        {
            return Err("loopback cost feeds cannot use an HTTP proxy".into());
        }
        egress
            .check_url(&url)
            .map_err(|_| "provider bill feed URL denied".to_owned())
    }
}
#[derive(Clone, Serialize)]
pub struct FeedStatus {
    pub id: String,
    pub upstream: String,
    pub last_attempt: Option<u64>,
    pub last_success: Option<u64>,
    pub last_error: Option<String>,
    pub created: u64,
    pub replayed: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_snapshot: Option<CostSnapshot>,
}
#[derive(Clone, Serialize)]
struct CostSnapshot {
    starting_at: String,
    ending_at: String,
    data_refreshed_at: Option<String>,
    currency: &'static str,
    amount_micros: Option<i64>,
    row_count: usize,
    coverage: &'static str,
}

struct Feed {
    id: String,
    upstream: String,
    url: Url,
    authorization: Option<HeaderValue>,
    anthropic_cost: Option<anthropic::Spec>,
    openai_cost: Option<openai::Spec>,
    interval: Duration,
}
pub struct ProviderBillFeeds {
    feeds: Vec<Feed>,
    status: Mutex<BTreeMap<String, FeedStatus>>,
}
impl ProviderBillFeeds {
    pub fn load(specs: &BTreeMap<String, FeedSpec>) -> Result<Self, String> {
        let mut feeds = Vec::new();
        let mut status = BTreeMap::new();
        for (id, spec) in specs {
            if !valid_name(id)
                || !valid_upstream(&spec.upstream)
                || !(1..=86400).contains(&spec.interval_seconds)
            {
                return Err("invalid provider bill feed".into());
            }
            let url =
                Url::parse(&spec.url).map_err(|_| "invalid provider bill feed URL".to_owned())?;
            spec.validate_report(&url)?;
            let authorization = spec
                .token_env
                .as_ref()
                .map(|name| {
                    if !env_name(name) {
                        return Err("invalid provider bill feed credential".to_owned());
                    }
                    let value = std::env::var(name)
                        .map_err(|_| "provider bill feed credential unavailable".to_owned())?;
                    if value.is_empty() || value.trim() != value || value.len() > 8192 {
                        return Err("invalid provider bill feed credential".to_owned());
                    }
                    let value = if spec.anthropic_cost.is_some() {
                        value
                    } else {
                        format!("Bearer {value}")
                    };
                    let mut header = HeaderValue::from_str(&value)
                        .map_err(|_| "invalid provider bill feed credential".to_owned())?;
                    header.set_sensitive(true);
                    Ok(header)
                })
                .transpose()?;
            feeds.push(Feed {
                id: id.clone(),
                upstream: spec.upstream.clone(),
                url,
                authorization,
                anthropic_cost: spec.anthropic_cost.clone(),
                openai_cost: spec.openai_cost.clone(),
                interval: Duration::from_secs(spec.interval_seconds),
            });
            status.insert(
                id.clone(),
                FeedStatus {
                    id: id.clone(),
                    upstream: spec.upstream.clone(),
                    last_attempt: None,
                    last_success: None,
                    last_error: None,
                    created: 0,
                    replayed: 0,
                    cost_snapshot: None,
                },
            );
        }
        Ok(Self {
            feeds,
            status: Mutex::new(status),
        })
    }
    pub fn snapshot(&self) -> Result<Vec<FeedStatus>, ()> {
        Ok(self
            .status
            .lock()
            .map_err(|_| ())?
            .values()
            .cloned()
            .collect())
    }
    fn update(&self, id: &str, apply: impl FnOnce(&mut FeedStatus)) {
        if let Ok(mut status) = self.status.lock()
            && let Some(entry) = status.get_mut(id)
        {
            apply(entry);
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedPayload {
    bills: Vec<ProviderBillInput>,
}
fn now() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|v| v.as_secs())
}
async fn download(
    g: &Gateway,
    url: &Url,
    request: reqwest::RequestBuilder,
    deadline: Instant,
) -> Result<Vec<u8>, &'static str> {
    if !g.permits_upstream(url) {
        return Err("egress_denied");
    }
    let mut response = timeout_at(deadline, request.send())
        .await
        .map_err(|_| "timeout")?
        .map_err(|_| "request_failed")?;
    if !response.status().is_success() || response.url() != url {
        return Err("request_failed");
    }
    if response
        .content_length()
        .is_some_and(|v| v > MAX_BODY as u64)
    {
        return Err("body_too_large");
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = timeout_at(deadline, response.chunk())
        .await
        .map_err(|_| "timeout")?
        .map_err(|_| "request_failed")?
    {
        if chunk.len() > MAX_BODY.saturating_sub(bytes.len()) {
            return Err("body_too_large");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn fetch(
    g: &Gateway,
    feeds: &ProviderBillFeeds,
    feed: &Feed,
) -> Result<Option<CostSnapshot>, &'static str> {
    if !g.shared_usage_ready().await {
        return Err("shared_usage_unavailable");
    }
    let deadline = Instant::now() + TIMEOUT;
    if let Some(analytics) = &feed.anthropic_cost {
        let key = feed
            .authorization
            .as_ref()
            .ok_or("missing_analytics_credential")?;
        return anthropic::fetch(analytics, g, &feed.url, key, deadline)
            .await
            .map(Some);
    }
    if let Some(analytics) = &feed.openai_cost {
        let key = feed
            .authorization
            .as_ref()
            .ok_or("missing_analytics_credential")?;
        return openai::fetch(analytics, g, &feed.url, key, deadline)
            .await
            .map(Some);
    }
    let store = g.usage.as_ref().ok_or("store_unavailable")?;
    let mut request = g.client.get(feed.url.clone());
    if let Some(value) = &feed.authorization {
        request = request.header(AUTHORIZATION, value.clone());
    }
    let bytes = download(g, &feed.url, request, deadline).await?;
    let payload: FeedPayload = serde_json::from_slice(&bytes).map_err(|_| "invalid_payload")?;
    if payload.bills.len() > MAX_BILLS
        || payload
            .bills
            .iter()
            .any(|bill| bill.upstream != feed.upstream)
    {
        return Err("invalid_payload");
    }
    for bill in payload.bills {
        let imported = timeout_at(deadline, store.import_provider_bill(bill))
            .await
            .map_err(|_| "timeout")?
            .map_err(|_| "import_failed")?;
        feeds.update(&feed.id, |status| {
            if imported.created {
                status.created = status.created.saturating_add(1)
            } else {
                status.replayed = status.replayed.saturating_add(1)
            }
        });
    }
    Ok(None)
}
pub async fn run(g: Arc<Gateway>) {
    let mut tasks = JoinSet::new();
    for index in 0..g.bill_feeds.feeds.len() {
        let g = Arc::clone(&g);
        tasks.spawn(async move {
            let feeds = &g.bill_feeds;
            let feed = &feeds.feeds[index];
            let mut interval = tokio::time::interval(feed.interval);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                feeds.update(&feed.id, |status| status.last_attempt = now());
                let result = fetch(&g, feeds, feed).await;
                let error = result.as_ref().err().copied();
                let mut changed = false;
                feeds.update(&feed.id, |status| {
                    changed = status.last_error.as_deref() != error;
                    status.last_error = error.map(str::to_owned);
                    if let Ok(snapshot) = result {
                        status.last_success = now();
                        status.cost_snapshot = snapshot;
                    }
                });
                if changed {
                    if let Some(error) = error {
                        tracing::warn!(event="provider_bill_feed_failed", source=%feed.id,
                            upstream=%feed.upstream, error);
                    } else {
                        tracing::info!(event="provider_bill_feed_recovered", source=%feed.id,
                            upstream=%feed.upstream);
                    }
                }
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_uses_existing_egress_and_interval_rules() {
        let policy = egress::Config {
            allowed_hosts: vec!["127.0.0.1".into()],
            allow_private: true,
            allow_http: true,
            ..egress::Config::default()
        };
        let mut feed = FeedSpec {
            url: "http://127.0.0.1/feed".into(),
            upstream: "provider".into(),
            anthropic_cost: None,
            openai_cost: None,
            token_env: Some("FEED_TOKEN".into()),
            interval_seconds: 300,
        };
        assert!(feed.validate("local", &|_| true, &policy).is_ok());
        assert!(feed.validate("local", &|_| false, &policy).is_err());
        feed.url = "https://outside.example/feed".into();
        assert!(feed.validate("local", &|_| true, &policy).is_err());
        feed.url = "http://127.0.0.1/feed".into();
        feed.interval_seconds = 0;
        assert!(feed.validate("local", &|_| true, &policy).is_err());
    }
}
