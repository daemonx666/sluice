use super::{Account, Candidate, Cooldown, Routing, Scope};
use crate::{
    config::{Config, Upstream as UpstreamConfig},
    credential::Credential,
    probe::ProbeResult,
};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

pub(crate) struct PreparedAccounts {
    accounts: BTreeMap<String, Vec<Account>>,
    canaries: BTreeMap<String, Vec<Option<crate::config::Canary>>>,
    revision: Option<String>,
}

impl PreparedAccounts {
    pub(crate) fn revision(mut self, revision: String) -> Self {
        self.revision = Some(revision);
        self
    }
}

#[derive(serde::Serialize)]
pub struct AccountStatus {
    pub upstream: String,
    pub account: String,
    pub state: &'static str,
    pub probe: Option<&'static str>,
    pub models: Vec<String>,
    pub model_sample_age_seconds: Option<u64>,
    pub quota_remaining: Option<f64>,
    pub qualification: Option<&'static str>,
}

impl Account {
    pub(super) fn new(name: &str, credential: Option<Arc<Credential>>) -> Self {
        static NEXT_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            name: name.into(),
            epoch: NEXT_EPOCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            credential,
            generation: None,
            rejected: false,
            exhausted: false,
            qualification_ttl: None,
            qualification_result: None,
            probe_version: 0,
            last_probe: None,
            models: Vec::new(),
            model_sample_at: None,
            quota_remaining: None,
            cooldown: None,
        }
    }
    fn qualification_status(&self, now: Instant) -> Option<&'static str> {
        self.qualification_ttl
            .map(|_| match self.qualification_result {
                None => "pending",
                Some((false, _)) => "denied",
                Some((true, until)) if until > now => "qualified",
                Some((true, _)) => "expired",
            })
    }

    pub(super) fn qualified_for_request(&self, now: Instant) -> bool {
        self.qualification_status(now)
            .is_none_or(|status| status == "qualified")
    }

    pub(super) fn candidate(&self, upstream: &str, model: &str) -> Option<Candidate> {
        Some(Candidate {
            upstream: upstream.into(),
            account: self.name.clone(),
            epoch: self.epoch,
            model: model.into(),
            credential: Arc::clone(self.credential.as_ref()?),
            generation: self.generation.clone(),
            probe_version: self.probe_version,
            converted: None,
            revision: String::new(),
            pending_session: None,
            scheduler_guard: None,
        })
    }
    pub(super) fn matches(&self, c: &Candidate) -> bool {
        self.name == c.account
            && self.generation == c.generation
            && self
                .credential
                .as_ref()
                .is_some_and(|v| Arc::ptr_eq(v, &c.credential))
    }
}

pub(super) fn load_accounts(
    name: &str,
    upstream: &UpstreamConfig,
    oauth_client: Option<&reqwest::Client>,
) -> Result<Vec<Account>, String> {
    upstream
        .accounts
        .iter()
        .map(|(id, spec)| {
            let cred = spec
                .enabled()
                .then(|| spec.load(oauth_client))
                .transpose()
                .map_err(|_| format!("could not load upstreams.{name}.accounts.{id}"))?
                .map(Arc::new);
            let mut account = Account::new(id, cred);
            account.generation = upstream.credential_generations.get(id).cloned();
            account.qualification_ttl = upstream
                .probe
                .as_ref()
                .and_then(|probe| probe.qualification.as_ref())
                .map(|config| super::Duration::from_secs(config.valid_secs));
            Ok(account)
        })
        .collect()
}

impl Routing {
    pub(crate) fn prepare_accounts(&self, config: &Config) -> Result<PreparedAccounts, String> {
        let mut loaded = BTreeMap::new();
        for (name, upstream) in &config.upstreams {
            loaded.insert(
                name.clone(),
                load_accounts(name, upstream, self.oauth_client.as_ref())?,
            );
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if loaded.keys().ne(state.upstreams.keys()) {
            return Err("upstream topology changed".into());
        }
        for (name, accounts) in &loaded {
            let old = &state.upstreams[name].accounts;
            for new in accounts {
                if let Some(previous) = old.iter().find(|a| a.name == new.name)
                    && new.generation.is_some()
                    && new.generation == previous.generation
                    && let (Some(old_credential), Some(new_credential)) =
                        (&previous.credential, &new.credential)
                    && !old_credential.equivalent(new_credential)
                {
                    return Err(format!(
                        "credential generation must change for upstreams.{name}.accounts.{}",
                        new.name
                    ));
                }
            }
        }
        Ok(PreparedAccounts {
            accounts: loaded,
            canaries: config
                .models
                .iter()
                .map(|(alias, targets)| {
                    (
                        alias.clone(),
                        targets.iter().map(|target| target.canary.clone()).collect(),
                    )
                })
                .collect(),
            revision: None,
        })
    }

    pub(crate) fn apply_accounts(&self, prepared: PreparedAccounts) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.canaries = prepared.canaries;
        if let Some(revision) = prepared.revision {
            state.revision = revision;
        }
        for (name, accounts) in prepared.accounts {
            let pool = state
                .upstreams
                .get_mut(&name)
                .expect("unchanged upstream topology");
            let next_id = pool.accounts.get(pool.next).map(|a| a.name.clone());
            let mut previous: BTreeMap<_, _> = std::mem::take(&mut pool.accounts)
                .into_iter()
                .map(|a| (a.name.clone(), a))
                .collect();
            for mut new in accounts {
                let old = previous.remove(&new.name);
                if let Some(old) = old {
                    let same = match (&old.credential, &new.credential) {
                        (Some(a), Some(b)) => a.equivalent(b),
                        (None, None) => true,
                        _ => false,
                    };
                    if same && old.generation == new.generation {
                        pool.accounts.push(old);
                        continue;
                    }
                    // A key rotation does not reset an active rate limit or a confirmed zero balance.
                    new.cooldown = old.cooldown;
                    new.exhausted = old.exhausted;
                }
                tracing::info!(event="account_changed",upstream=%name,account=%new.name,enabled=new.credential.is_some());
                pool.accounts.push(new);
            }
            for id in previous.keys() {
                tracing::info!(event="account_removed",upstream=%name,account=%id);
            }
            pool.next = next_id
                .and_then(|id| pool.accounts.iter().position(|a| a.name == id))
                .unwrap_or(0);
        }
    }

    pub fn set_initial_revision(&self, revision: String) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .revision = revision;
    }

    #[cfg(test)]
    pub fn canary_status(&self) -> (String, BTreeMap<String, Vec<Option<crate::config::Canary>>>) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (state.revision.clone(), state.canaries.clone())
    }

    pub fn current_revision(&self) -> String {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .revision
            .clone()
    }

    pub fn account_status(&self) -> Vec<AccountStatus> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let mut rows = Vec::new();
        for (upstream, pool) in &state.upstreams {
            for account in &pool.accounts {
                let status = if account.credential.is_none() {
                    "disabled"
                } else if account.rejected {
                    "rejected"
                } else if !account.qualified_for_request(now) {
                    "qualification_blocked"
                } else if account.exhausted {
                    "exhausted"
                } else if pool.cooldown.is_some_and(|v| v.active(now))
                    || account.cooldown.is_some_and(|v| v.active(now))
                {
                    "cooling"
                } else {
                    "available"
                };
                rows.push(AccountStatus {
                    upstream: upstream.clone(),
                    account: account.name.clone(),
                    state: status,
                    probe: account.last_probe,
                    models: account.models.clone(),
                    model_sample_age_seconds: account
                        .model_sample_at
                        .map(|at| now.saturating_duration_since(at).as_secs()),
                    quota_remaining: account.quota_remaining,
                    qualification: account.qualification_status(now),
                });
            }
        }
        rows
    }

    pub fn probe_candidates(&self, name: &str) -> Vec<Candidate> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let pool = &state.upstreams[name];
        let now = Instant::now();
        if pool.cooldown.is_some_and(|c| c.active(now)) {
            return Vec::new();
        }
        pool.accounts
            .iter()
            .filter(|a| !a.rejected && !a.cooldown.is_some_and(|c| c.active(now)))
            .filter_map(|a| a.candidate(name, ""))
            .collect()
    }

    pub fn dispatchable(&self, c: &Candidate) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::dispatchable_in(&state, c)
    }

    fn dispatchable_in(state: &super::State, c: &Candidate) -> bool {
        let pool = &state.upstreams[&c.upstream];
        let now = Instant::now();
        !pool.cooldown.is_some_and(|v| v.active(now))
            && pool.accounts.iter().any(|a| {
                a.matches(c)
                    && !a.rejected
                    && !a.exhausted
                    && a.qualified_for_request(now)
                    && !a.cooldown.is_some_and(|v| v.active(now))
            })
    }
    pub fn probe_current(&self, c: &Candidate) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let pool = &state.upstreams[&c.upstream];
        let now = Instant::now();
        !pool.cooldown.is_some_and(|v| v.active(now))
            && pool.accounts.iter().any(|a| {
                a.matches(c)
                    && !a.rejected
                    && a.probe_version == c.probe_version
                    && !a.cooldown.is_some_and(|v| v.active(now))
            })
    }

    pub fn apply_probe(&self, c: &Candidate, result: ProbeResult) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(pool) = state.upstreams.get_mut(&c.upstream) else {
            return false;
        };
        let Some(a) = pool.accounts.iter_mut().find(|a| a.matches(c)) else {
            return false;
        };
        if a.probe_version != c.probe_version || a.rejected {
            return false;
        }
        let (outcome, models, remaining, qualified) = match result {
            ProbeResult::Healthy {
                models,
                remaining,
                qualified,
            } => {
                a.exhausted = false;
                ("healthy", Some(models), remaining, qualified)
            }
            ProbeResult::Exhausted { models, qualified } => {
                a.exhausted = true;
                ("exhausted", Some(models), Some(0.0), qualified)
            }
            ProbeResult::Rejected => {
                a.rejected = true;
                ("rejected", None, None, None)
            }
            ProbeResult::Temporary => ("temporary", None, None, None),
            ProbeResult::QuotaUnavailable { models, qualified } => {
                ("quota_unavailable", Some(models), None, qualified)
            }
            ProbeResult::RateLimited { scope, duration } => {
                let cooldown = Instant::now()
                    .checked_add(duration)
                    .map_or(Cooldown::Indefinite, Cooldown::Until);
                let slot = match scope {
                    Scope::Account => &mut a.cooldown,
                    Scope::Upstream => &mut pool.cooldown,
                };
                *slot = Some(slot.map_or(cooldown, |previous| previous.longer(cooldown)));
                ("rate_limited", None, None, None)
            }
        };
        a.probe_version = a.probe_version.wrapping_add(1);
        a.quota_remaining = remaining;
        if let (Some(sample), Some(ttl), Some(wall_now)) =
            (qualified, a.qualification_ttl, crate::auth::unix_seconds())
            && sample.unix_seconds <= wall_now.saturating_add(5)
        {
            let now = Instant::now();
            let previous = a.qualification_status(now);
            let age = super::Duration::from_secs(wall_now.saturating_sub(sample.unix_seconds));
            a.qualification_result = Some((sample.qualified, now + ttl.saturating_sub(age)));
            let current = a.qualification_status(now);
            if previous != current {
                tracing::info!(event="account_qualification",upstream=%c.upstream,account=%c.account,previous,current);
            }
        }
        if let Some(mut models) = models {
            a.model_sample_at = Some(Instant::now());
            models.sort_unstable();
            if a.models != models {
                tracing::info!(event="models_discovered",upstream=%c.upstream,account=%c.account,models=?models);
                a.models = models;
            }
        }
        tracing::info!(event="account_probe",upstream=%c.upstream,account=%c.account,outcome,remaining,model_count=a.models.len());
        if a.last_probe != Some(outcome) && (a.last_probe.is_some() || outcome != "healthy") {
            tracing::warn!(event="account_alert",upstream=%c.upstream,account=%c.account,previous=a.last_probe,outcome);
        }
        a.last_probe = Some(outcome);
        true
    }
}

#[cfg(test)]
mod cache_epoch_tests {
    use super::*;

    #[test]
    fn candidates_preserve_distinct_epochs_for_recreated_accounts() {
        let credential = Arc::new(Credential::fixture_bearer());
        let old = Account::new("same-account", Some(Arc::clone(&credential)));
        let replacement = Account::new("same-account", Some(credential));
        let old_candidate = old.candidate("upstream", "model").unwrap();
        let new_candidate = replacement.candidate("upstream", "model").unwrap();
        assert_eq!(old_candidate.epoch, old.epoch);
        assert_eq!(new_candidate.epoch, replacement.epoch);
        assert_ne!(old_candidate.epoch, new_candidate.epoch);
    }
}
