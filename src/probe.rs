use crate::{
    credential::AuthFailure,
    distributed_traffic::{ProbeAction, ProbeKey},
    gateway::Gateway,
    routing::{Candidate, Scope},
};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{sleep, timeout},
};

const MAX_BODY: usize = 1024 * 1024;
const MAX_MODELS: usize = 4096;
const MAX_MODEL_ID: usize = 256;
const MAX_CONCURRENT: usize = 16;
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProbeConfig {
    pub interval_secs: u64,
    #[serde(default)]
    pub shared: bool,
    #[serde(default = "default_models_path")]
    pub models_path: String,
    #[serde(default)]
    pub quota_path: Option<String>,
    #[serde(default)]
    pub quota_remaining_pointer: Option<String>,
    pub qualification: Option<QualificationConfig>,
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct QualificationConfig {
    path: String,
    pointer: String,
    expected: Option<String>,
    pub valid_secs: u64,
}

impl QualificationConfig {
    fn validate(&self) -> bool {
        valid_path(&self.path)
            && valid_json_pointer(&self.pointer)
            && (1..=604_800).contains(&self.valid_secs)
            && self.expected.as_deref().is_none_or(|value| {
                !value.is_empty()
                    && value.len() <= 256
                    && value.trim() == value
                    && !value.chars().any(char::is_control)
            })
    }

    fn parse(&self, body: &[u8]) -> Option<bool> {
        let document: serde_json::Value = serde_json::from_slice(body).ok()?;
        let value = document.pointer(&self.pointer)?;
        match self.expected.as_deref() {
            Some(expected) => value.as_str().map(|known| known == expected),
            None => value.as_bool(),
        }
    }
}

fn default_models_path() -> String {
    "models".into()
}

impl ProbeConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=86400).contains(&self.interval_secs) {
            return Err("probe interval_secs must be between 1 and 86400".into());
        }
        if !valid_path(&self.models_path)
            || self.quota_path.as_deref().is_some_and(|p| !valid_path(p))
        {
            return Err("probe paths must be safe relative paths".into());
        }
        if self
            .quota_remaining_pointer
            .as_deref()
            .is_some_and(|pointer| self.quota_path.is_none() || !valid_json_pointer(pointer))
        {
            return Err(
                "quota_remaining_pointer requires quota_path and a valid JSON pointer".into(),
            );
        }
        if self
            .qualification
            .as_ref()
            .is_some_and(|settings| !settings.validate())
        {
            return Err("invalid probe qualification".into());
        }
        Ok(())
    }
}

fn valid_json_pointer(pointer: &str) -> bool {
    pointer.starts_with('/')
        && pointer.len() <= 512
        && !pointer.chars().any(char::is_control)
        && pointer
            .match_indices('~')
            .all(|(index, _)| matches!(pointer.as_bytes().get(index + 1), Some(b'0' | b'1')))
}

fn valid_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 512
        && path.split('/').all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
        })
}

#[derive(Serialize, Deserialize)]
pub struct QualificationSample {
    pub qualified: bool,
    pub unix_seconds: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeResult {
    Healthy {
        models: Vec<String>,
        remaining: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        qualified: Option<QualificationSample>,
    },
    Rejected,
    QuotaUnavailable {
        models: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        qualified: Option<QualificationSample>,
    },
    Exhausted {
        models: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        qualified: Option<QualificationSample>,
    },
    Temporary,
    RateLimited {
        scope: Scope,
        duration: Duration,
    },
}

/// Each upstream has its own schedule; the semaphore bounds total in-flight work.
pub async fn run(g: Arc<Gateway>) {
    let limit = Arc::new(Semaphore::new(MAX_CONCURRENT));
    let mut tasks = tokio::task::JoinSet::new();
    for (name, upstream) in &g.config.upstreams {
        let Some(config) = upstream.probe.clone() else {
            continue;
        };
        let name = name.clone();
        let base_url = upstream.base_url.clone();
        let g = Arc::clone(&g);
        let limit = Arc::clone(&limit);
        tasks.spawn(async move {
            let mut samples = HashMap::new();
            loop {
                let candidates = g.routing.probe_candidates(&name);
                let mut awaiting_sample = false;
                samples.retain(|id, _| candidates.iter().any(|candidate| &candidate.account == id));
                for candidate in candidates {
                    let Ok(_permit) = limit.acquire().await else {
                        return;
                    };
                    if !g.routing.probe_current(&candidate) {
                        continue;
                    }
                    if config.shared {
                        coordinated_probe(&g, &candidate, &base_url, &config, &mut samples).await;
                        awaiting_sample |= !samples.contains_key(&candidate.account);
                    } else {
                        let result = checked_probe(&g, &candidate, &base_url, &config).await;
                        g.routing.apply_probe(&candidate, result);
                    }
                }
                let delay = if awaiting_sample {
                    Duration::from_millis(250)
                } else {
                    Duration::from_secs(config.interval_secs)
                };
                sleep(delay).await;
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

async fn checked_probe(
    g: &Gateway,
    candidate: &Candidate,
    base_url: &str,
    config: &ProbeConfig,
) -> ProbeResult {
    timeout(PROBE_TIMEOUT, probe(g, candidate, base_url, config))
        .await
        .unwrap_or(ProbeResult::Temporary)
}

async fn coordinated_probe(
    g: &Gateway,
    candidate: &Candidate,
    base_url: &str,
    config: &ProbeConfig,
    samples: &mut HashMap<String, String>,
) {
    let Some((shared, generation)) = g
        .distributed_traffic
        .as_ref()
        .zip(candidate.generation.as_deref())
    else {
        return;
    };
    let key = || ProbeKey {
        upstream: &candidate.upstream,
        account: &candidate.account,
        generation,
    };
    match shared.poll_probe(key()).await {
        Ok(ProbeAction::Wait) => {}
        Ok(ProbeAction::Sample { token, result }) => {
            if samples.get(&candidate.account) == Some(&token) {
                return;
            }
            if let Ok(result) = serde_json::from_str::<ProbeResult>(&result)
                && g.routing.apply_probe(candidate, result)
            {
                samples.insert(candidate.account.clone(), token);
            }
        }
        Ok(ProbeAction::Run(token)) => {
            if !g.routing.probe_current(candidate) {
                return;
            }
            let result = checked_probe(g, candidate, base_url, config).await;
            if !g.routing.probe_current(candidate) {
                return;
            }
            // Redis owns the cooldown deadline. Followers never restart it from a delayed sample.
            let sample = if matches!(result, ProbeResult::RateLimited { .. }) {
                &ProbeResult::Temporary
            } else {
                &result
            };
            let Ok(encoded) = serde_json::to_string(sample) else {
                return;
            };
            let confirmed = shared
                .complete_probe(
                    key(),
                    &token,
                    &encoded,
                    Duration::from_secs(config.interval_secs),
                )
                .await;
            if !matches!(confirmed, Ok(true)) {
                return;
            }
            let cooldown = match &result {
                ProbeResult::RateLimited { scope, duration } => Some((*scope, *duration)),
                _ => None,
            };
            if g.routing.apply_probe(candidate, result) {
                samples.insert(candidate.account.clone(), token);
                if let Some((scope, duration)) = cooldown {
                    let _ = shared
                        .publish_cooldown(&candidate.upstream, &candidate.account, scope, duration)
                        .await;
                }
            }
        }
        Err(_) => {
            tracing::warn!(event="shared_probe_unavailable", upstream=%candidate.upstream, account=%candidate.account);
        }
    }
}

async fn probe(
    g: &Gateway,
    candidate: &Candidate,
    base_url: &str,
    config: &ProbeConfig,
) -> ProbeResult {
    let models = match get(g, candidate, base_url, &config.models_path, true).await {
        Ok(body) => match parse_models(&body) {
            Some(models) => models,
            None => return ProbeResult::Temporary,
        },
        Err(result) => return result,
    };
    let qualified = if let Some(qualification) = &config.qualification {
        match get(g, candidate, base_url, &qualification.path, false).await {
            Ok(body) => qualification.parse(&body).and_then(|qualified| {
                Some(QualificationSample {
                    qualified,
                    unix_seconds: crate::auth::unix_seconds()?,
                })
            }),
            Err(ProbeResult::Temporary) => None,
            Err(result) => return result,
        }
    } else {
        None
    };
    let remaining = if let Some(path) = &config.quota_path {
        let body = match get(g, candidate, base_url, path, false).await {
            Ok(body) => body,
            Err(ProbeResult::Temporary) => {
                return ProbeResult::QuotaUnavailable { models, qualified };
            }
            Err(result) => return result,
        };
        match parse_quota(&body, config.quota_remaining_pointer.as_deref()) {
            Some(0.0) => return ProbeResult::Exhausted { models, qualified },
            Some(value) => Some(value),
            None => return ProbeResult::QuotaUnavailable { models, qualified },
        }
    } else {
        None
    };
    ProbeResult::Healthy {
        models,
        remaining,
        qualified,
    }
}

async fn get(
    g: &Gateway,
    candidate: &Candidate,
    base_url: &str,
    path: &str,
    checks_identity: bool,
) -> Result<Vec<u8>, ProbeResult> {
    if !valid_path(path) {
        return Err(ProbeResult::Temporary);
    }
    let url = format!("{}/{}", base_url.trim_end_matches('/'), path);
    let mut request = g
        .client
        .get(url)
        .build()
        .map_err(|_| ProbeResult::Temporary)?;
    if !g.permits_upstream(request.url()) {
        return Err(ProbeResult::Temporary);
    }
    match candidate
        .credential
        .authorize(&g.client, &mut request)
        .await
    {
        Ok(()) => {}
        Err(AuthFailure::Rejected) => return Err(ProbeResult::Rejected),
        Err(AuthFailure::Temporary) => return Err(ProbeResult::Temporary),
    }
    if !g.routing.probe_current(candidate) {
        return Err(ProbeResult::Temporary);
    }
    let sent_bearer = request
        .headers()
        .get(reqwest::header::AUTHORIZATION)
        .cloned();
    let mut response = g
        .client
        .execute(request)
        .await
        .map_err(|_| ProbeResult::Temporary)?;
    match response.status() {
        // A separate billing endpoint may require a different permission even when
        // the same credential successfully listed models immediately beforehand.
        StatusCode::UNAUTHORIZED if !checks_identity => return Err(ProbeResult::Temporary),
        StatusCode::UNAUTHORIZED => {
            return Err(
                if candidate
                    .credential
                    .authentication_rejected(sent_bearer.as_ref())
                    .await
                {
                    ProbeResult::Rejected
                } else {
                    ProbeResult::Temporary
                },
            );
        }
        StatusCode::TOO_MANY_REQUESTS => {
            let scope = if response
                .headers()
                .get("x-ratelimit-scope")
                .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"account"))
            {
                Scope::Account
            } else {
                Scope::Upstream
            };
            return Err(ProbeResult::RateLimited {
                scope,
                duration: crate::gateway::retry_after(response.headers()),
            });
        }
        status if !status.is_success() => return Err(ProbeResult::Temporary),
        _ => {}
    }
    candidate
        .credential
        .authentication_accepted(sent_bearer.as_ref())
        .await;
    if response
        .content_length()
        .is_some_and(|n| n > MAX_BODY as u64)
    {
        return Err(ProbeResult::Temporary);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ProbeResult::Temporary)? {
        if chunk.len() > MAX_BODY.saturating_sub(body.len()) {
            return Err(ProbeResult::Temporary);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[derive(Deserialize)]
struct ModelList {
    data: Vec<Model>,
}
#[derive(Deserialize)]
struct Model {
    id: String,
}
fn parse_models(body: &[u8]) -> Option<Vec<String>> {
    let list: ModelList = serde_json::from_slice(body).ok()?;
    if list.data.len() > MAX_MODELS {
        return None;
    }
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    for model in list.data {
        if model.id.is_empty()
            || model.id.len() > MAX_MODEL_ID
            || model.id.trim() != model.id
            || model.id.chars().any(char::is_control)
        {
            return None;
        }
        if seen.insert(model.id.clone()) {
            result.push(model.id);
        }
    }
    Some(result)
}
#[derive(Deserialize)]
struct Quota {
    remaining: f64,
}
fn parse_quota(body: &[u8], pointer: Option<&str>) -> Option<f64> {
    let value = match pointer {
        Some(pointer) => serde_json::from_slice::<serde_json::Value>(body)
            .ok()?
            .pointer(pointer)?
            .as_f64()?,
        None => serde_json::from_slice::<Quota>(body).ok()?.remaining,
    };
    (value.is_finite() && value >= 0.0).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn paths_are_relative_and_cannot_escape() {
        for path in ["models", "billing/quota", "v1.2/models"] {
            assert!(valid_path(path));
        }
        for path in [
            "",
            "/models",
            "//host/x",
            "https://host",
            "../models",
            "a/../b",
            "a/%2e%2e/b",
            "a?x=1",
            "a#b",
            "a\\b",
            "a//b",
        ] {
            assert!(!valid_path(path), "{path}");
        }
    }
    #[test]
    fn qualification_accepts_explicit_boolean_or_configured_subscription_value() {
        let mut config: QualificationConfig =
            toml::from_str("path='account'\npointer='/plan'\nvalid_secs=30").unwrap();
        assert!(config.validate());
        assert_eq!(config.parse(br#"{"plan":false}"#), Some(false));
        assert_eq!(config.parse(br#"{"plan":"pro"}"#), None);
        config.expected = Some("pro".into());
        assert_eq!(config.parse(br#"{"plan":"pro"}"#), Some(true));
        assert_eq!(config.parse(br#"{"plan":"trial"}"#), Some(false));
        assert_eq!(config.parse(br#"{"error":"unavailable"}"#), None);
    }

    #[test]
    fn bounded_models_and_quota_are_validated() {
        assert_eq!(
            parse_models(br#"{"data":[{"id":"a"},{"id":"a"},{"id":"b"}]}"#),
            Some(vec!["a".into(), "b".into()])
        );
        assert!(parse_models(br#"{"data":[{"id":""}]}"#).is_none());
        assert_eq!(parse_quota(br#"{"remaining":0}"#, None), Some(0.0));
        assert!(parse_quota(br#"{"remaining":-1}"#, None).is_none());
        assert!(parse_quota(br#"{"remaining":"10"}"#, None).is_none());
        assert!(valid_json_pointer("/quota/balance~1credits"));
        assert!(!valid_json_pointer("/quota/~2"));
        assert!(!valid_json_pointer("quota/remaining"));
        let nested = br#"{"quota":{"balance/credits":2.5,"string":"10"}}"#;
        assert_eq!(
            parse_quota(nested, Some("/quota/balance~1credits")),
            Some(2.5)
        );
        assert!(parse_quota(nested, Some("/quota/string")).is_none());
        assert!(parse_quota(nested, Some("/quota/missing")).is_none());
    }
}
