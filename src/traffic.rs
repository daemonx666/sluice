use serde::Deserialize;
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};
use std::time::{Duration, Instant};

#[derive(Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct TrafficConfig {
    pub callers: BTreeMap<String, Limits>,
    pub models: BTreeMap<String, Limits>,
    pub accounts: BTreeMap<String, BTreeMap<String, Limits>>,
}

#[derive(Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub requests_per_minute: Option<NonZeroU32>,
    pub max_concurrent: Option<NonZeroU32>,
}

impl Limits {
    fn empty(&self) -> bool {
        self.requests_per_minute.is_none() && self.max_concurrent.is_none()
    }
}

impl TrafficConfig {
    pub fn validate(&self, cfg: &crate::config::Config) -> Result<(), String> {
        for (name, limits) in &self.callers {
            if !cfg.callers.contains_key(name) || limits.empty() {
                return Err(format!("unknown caller or empty traffic policy: {name}"));
            }
        }
        for (name, limits) in &self.models {
            if !cfg.models.contains_key(name) || limits.empty() {
                return Err(format!("unknown model or empty traffic policy: {name}"));
            }
        }
        for (upstream, accounts) in &self.accounts {
            if !cfg.upstreams.contains_key(upstream) || accounts.is_empty() {
                return Err(format!(
                    "unknown upstream or empty traffic policy: {upstream}"
                ));
            }
            for (account, limits) in accounts {
                if account.is_empty()
                    || account.trim() != account
                    || account.chars().any(char::is_control)
                    || limits.empty()
                {
                    return Err(format!(
                        "invalid account ID or empty traffic policy in upstream: {upstream}"
                    ));
                }
            }
        }
        Ok(())
    }
}

struct Entry {
    limits: Limits,
    requests: VecDeque<Instant>,
    active: Arc<AtomicU32>,
}

impl Entry {
    fn new(limits: &Limits) -> Self {
        Self {
            limits: limits.clone(),
            requests: VecDeque::new(),
            active: Arc::new(AtomicU32::new(0)),
        }
    }

    fn check(&mut self, now: Instant, scope: &'static str) -> Result<(), Limited> {
        while self
            .requests
            .front()
            .is_some_and(|time| now.duration_since(*time) >= Duration::from_secs(60))
        {
            self.requests.pop_front();
        }
        if let Some(max) = self.limits.requests_per_minute
            && self.requests.len() >= max.get() as usize
        {
            let remaining = Duration::from_secs(60) - now.duration_since(self.requests[0]);
            return Err(Limited {
                scope,
                kind: "rate",
                retry_after: Some(remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0)),
            });
        }
        if self
            .limits
            .max_concurrent
            .is_some_and(|max| self.active.load(Ordering::Acquire) >= max.get())
        {
            return Err(Limited {
                scope,
                kind: "concurrency",
                retry_after: None,
            });
        }
        Ok(())
    }

    fn commit(&mut self, now: Instant) -> Option<Permit> {
        if self.limits.requests_per_minute.is_some() {
            self.requests.push_back(now);
        }
        if self.limits.max_concurrent.is_some() {
            self.active.fetch_add(1, Ordering::AcqRel);
            return Some(Permit(Arc::clone(&self.active)));
        }
        None
    }
}

struct Permit(Arc<AtomicU32>);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Default)]
pub struct Admission {
    request_charged: bool,
    caller: Option<Permit>,
    model: Option<Permit>,
    account: Option<Permit>,
}
impl Admission {
    pub fn release_account(&mut self) {
        self.account = None;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limited {
    pub scope: &'static str,
    pub kind: &'static str,
    pub retry_after: Option<u64>,
}

impl Limited {
    pub fn code(self) -> &'static str {
        if self.kind == "rate" {
            "local_rate_limit"
        } else {
            "local_concurrency_limit"
        }
    }
}

#[derive(Default)]
pub struct Traffic {
    callers: BTreeMap<String, Entry>,
    models: BTreeMap<String, Entry>,
    accounts: BTreeMap<String, BTreeMap<String, Entry>>,
}

pub struct Transaction<'a> {
    state: &'a mut Traffic,
    now: Instant,
}

impl Traffic {
    pub fn new(config: &TrafficConfig) -> Self {
        let entries = |items: &BTreeMap<String, Limits>| {
            items
                .iter()
                .map(|(name, limits)| (name.clone(), Entry::new(limits)))
                .collect()
        };
        Self {
            callers: entries(&config.callers),
            models: entries(&config.models),
            accounts: config
                .accounts
                .iter()
                .map(|(name, accounts)| (name.clone(), entries(accounts)))
                .collect(),
        }
    }
    pub fn transaction(&mut self) -> Transaction<'_> {
        Transaction {
            state: self,
            now: Instant::now(),
        }
    }
}

impl Transaction<'_> {
    pub fn check_request(
        &mut self,
        caller: &str,
        alias: &str,
        admission: &Admission,
    ) -> Result<(), Limited> {
        if admission.request_charged {
            return Ok(());
        }
        if let Some(entry) = self.state.callers.get_mut(caller) {
            entry.check(self.now, "caller")?;
        }
        if let Some(entry) = self.state.models.get_mut(alias) {
            entry.check(self.now, "model")?;
        }
        Ok(())
    }
    pub fn check_account(&mut self, upstream: &str, account: &str) -> Result<(), Limited> {
        if let Some(entry) = self
            .state
            .accounts
            .get_mut(upstream)
            .and_then(|accounts| accounts.get_mut(account))
        {
            entry.check(self.now, "account")?;
        }
        Ok(())
    }
    pub fn commit(
        &mut self,
        caller: &str,
        alias: &str,
        upstream: &str,
        account: &str,
        admission: &mut Admission,
    ) {
        assert!(
            admission.account.is_none(),
            "release account permit before retry"
        );
        if !admission.request_charged {
            admission.caller = self
                .state
                .callers
                .get_mut(caller)
                .and_then(|entry| entry.commit(self.now));
            admission.model = self
                .state
                .models
                .get_mut(alias)
                .and_then(|entry| entry.commit(self.now));
            admission.request_charged = true;
        }
        if let Some(entry) = self
            .state
            .accounts
            .get_mut(upstream)
            .and_then(|accounts| accounts.get_mut(account))
        {
            admission.account = entry.commit(self.now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn limit(rate: Option<u32>, concurrent: Option<u32>) -> Limits {
        Limits {
            requests_per_minute: rate.and_then(NonZeroU32::new),
            max_concurrent: concurrent.and_then(NonZeroU32::new),
        }
    }
    fn traffic() -> Traffic {
        Traffic::new(&TrafficConfig {
            callers: [("c".into(), limit(Some(2), Some(1)))].into(),
            models: [("m".into(), limit(Some(2), None))].into(),
            accounts: [(
                "u".into(),
                [
                    ("a".into(), limit(Some(1), Some(1))),
                    ("b".into(), limit(Some(2), Some(1))),
                ]
                .into(),
            )]
            .into(),
        })
    }
    #[test]
    fn exact_window_and_rounding() {
        let mut entry = Entry::new(&limit(Some(1), None));
        let start = Instant::now();
        entry.commit(start);
        assert_eq!(
            entry
                .check(start + Duration::from_millis(59_001), "caller")
                .unwrap_err()
                .retry_after,
            Some(1)
        );
        assert_eq!(
            entry.check(start + Duration::from_secs(60), "caller"),
            Ok(())
        );
    }
    #[test]
    fn rejection_does_not_charge_other_scopes() {
        let mut t = traffic();
        let mut first = Admission::default();
        {
            let mut tx = t.transaction();
            tx.check_request("c", "m", &first).unwrap();
            tx.check_account("u", "a").unwrap();
            tx.commit("c", "m", "u", "a", &mut first);
        }
        drop(first);
        let mut next = Admission::default();
        {
            let mut tx = t.transaction();
            tx.check_request("c", "m", &next).unwrap();
            assert_eq!(tx.check_account("u", "a").unwrap_err().scope, "account");
            tx.check_account("u", "b").unwrap();
            tx.commit("c", "m", "u", "b", &mut next);
        }
        drop(next);
        let mut tx = t.transaction();
        assert_eq!(
            tx.check_request("c", "m", &Admission::default())
                .unwrap_err()
                .scope,
            "caller"
        );
        assert!(tx.check_account("u", "b").is_ok());
    }
    #[test]
    fn retry_releases_account_but_keeps_request_and_drop_is_safe_during_transaction() {
        let mut t = traffic();
        let mut admission = Admission::default();
        let mut tx = t.transaction();
        tx.check_request("c", "m", &admission).unwrap();
        tx.check_account("u", "a").unwrap();
        tx.commit("c", "m", "u", "a", &mut admission);
        assert_eq!(
            tx.check_request("c", "m", &Admission::default())
                .unwrap_err()
                .kind,
            "concurrency"
        );
        admission.release_account();
        tx.check_request("c", "m", &admission).unwrap();
        tx.check_account("u", "b").unwrap();
        tx.commit("c", "m", "u", "b", &mut admission);
        drop(admission);
        assert!(tx.check_request("c", "m", &Admission::default()).is_ok());
        assert!(tx.check_account("u", "b").is_ok());
    }
    #[test]
    fn deployed_example_uses_all_three_scopes() {
        let cfg: crate::config::Config =
            toml::from_str(include_str!("../examples/team-traffic.toml")).unwrap();
        assert!(cfg.validate(|_| true).is_ok());
        assert_eq!(
            cfg.traffic.callers["automation"]
                .max_concurrent
                .unwrap()
                .get(),
            4
        );
        assert!(cfg.traffic.models.contains_key("team-chat"));
        assert_eq!(cfg.traffic.accounts["primary"].len(), 2);
    }

    #[test]
    fn validation_and_deserialization() {
        let cfg: crate::config::Config =
            toml::from_str(include_str!("../sluice.example.toml")).unwrap();
        let mut tc: TrafficConfig =
            toml::from_str("[accounts.primary.future]\nmax_concurrent = 1\n").unwrap();
        assert!(tc.validate(&cfg).is_ok());
        tc.accounts
            .get_mut("primary")
            .unwrap()
            .insert(" bad".into(), limit(Some(1), None));
        assert!(tc.validate(&cfg).is_err());
        assert!(toml::from_str::<TrafficConfig>("[callers.team-a]\nmax_concurrent = 0\n").is_err());
        assert!(toml::from_str::<TrafficConfig>("[callers.team-a]\ntypo = 1\n").is_err());
    }
}
