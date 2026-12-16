use serde::Deserialize;
mod policy;
mod request;
mod tokens;
pub use policy::{Identity, Rule};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU32;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};
use std::time::{Duration, Instant};

#[derive(Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct TrafficConfig {
    pub websocket_events: bool,
    pub ip: Option<Limits>,
    pub rules: Vec<Rule>,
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
        if self.ip.as_ref().is_some_and(Limits::empty) {
            return Err("empty IP traffic policy".into());
        }
        self.validate_rules(cfg)?;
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
    tokens: tokens::TokenWindow,
    limits: Limits,
    requests: VecDeque<Instant>,
    active: Arc<AtomicU32>,
    ip_expiry: Option<Instant>,
}

impl Entry {
    fn new(limits: &Limits) -> Self {
        Self {
            tokens: tokens::TokenWindow::default(),
            limits: limits.clone(),
            requests: VecDeque::new(),
            active: Arc::new(AtomicU32::new(0)),
            ip_expiry: None,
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
        if let Some(rate) = self.limits.requests_per_minute {
            if self.requests.len() >= rate.get() as usize {
                self.requests.pop_front();
            }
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
    token_permits: Vec<tokens::TokenPermit>,
    pub identity: Identity,
    rules: Vec<Permit>,
    upstream_rules: Vec<Permit>,
    request_charged: bool,
    caller: Option<Permit>,
    ip: Option<Permit>,
    model: Option<Permit>,
    account: Option<Permit>,
}
impl Admission {
    pub fn release_account(&mut self) {
        self.token_permits.clear();
        self.account = None;
        self.upstream_rules.clear();
    }
    pub fn settle_tokens(&self, input: Option<u64>, output: Option<u64>) {
        for permit in &self.token_permits {
            permit.settle(input, output);
        }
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
        if self.kind == "capacity" && self.scope == "caller" {
            "local_caller_capacity"
        } else if self.kind == "capacity" {
            "local_ip_capacity"
        } else if self.kind == "token" {
            "local_token_limit"
        } else if self.kind == "rate" {
            "local_rate_limit"
        } else {
            "local_concurrency_limit"
        }
    }
}

#[derive(Default)]
pub struct Traffic {
    ip_limits: Option<Limits>,
    ips: BTreeMap<std::net::IpAddr, Entry>,
    ip_expirations: BTreeSet<(Instant, std::net::IpAddr)>,
    rules: Vec<(Rule, Entry)>,
    callers: BTreeMap<String, Entry>,
    /// Relay callers, whose limits come with each request from their group.
    /// Entries are created on first use and dropped once idle, like IPs.
    group_callers: BTreeMap<String, Entry>,
    group_expirations: BTreeSet<(Instant, String)>,
    models: BTreeMap<String, Entry>,
    accounts: BTreeMap<String, BTreeMap<String, Entry>>,
}

const MAX_GROUP_CALLERS: usize = 65536;

/// Drops up to 64 expired, idle entries; busy ones are checked again later.
fn reclaim<K: Ord + Clone>(
    entries: &mut BTreeMap<K, Entry>,
    expirations: &mut BTreeSet<(Instant, K)>,
    now: Instant,
) {
    for _ in 0..64 {
        let Some((expiry, key)) = expirations.first().cloned() else {
            break;
        };
        if expiry > now {
            break;
        }
        expirations.remove(&(expiry, key.clone()));
        let entry = entries.get_mut(&key).expect("expiry index invariant");
        while entry
            .requests
            .front()
            .is_some_and(|at| now.duration_since(*at) >= Duration::from_secs(60))
        {
            entry.requests.pop_front();
        }
        if entry.requests.is_empty() && entry.active.load(Ordering::Acquire) == 0 {
            entries.remove(&key);
        } else {
            let next = now + Duration::from_secs(1);
            entry.ip_expiry = Some(next);
            expirations.insert((next, key));
        }
    }
}

fn touch<K: Ord + Clone>(
    entries: &mut BTreeMap<K, Entry>,
    expirations: &mut BTreeSet<(Instant, K)>,
    key: &K,
    now: Instant,
) {
    let entry = entries.get_mut(key).expect("tracked entry");
    if let Some(old) = entry.ip_expiry {
        expirations.remove(&(old, key.clone()));
    }
    let expiry = now + Duration::from_secs(60);
    entry.ip_expiry = Some(expiry);
    expirations.insert((expiry, key.clone()));
}

pub struct Transaction<'a> {
    state: &'a mut Traffic,
    now: Instant,
}

impl Traffic {
    #[cfg(test)]
    pub(crate) fn ip_counts(&self) -> (usize, usize) {
        (self.ips.len(), self.ip_expirations.len())
    }
    pub fn new(config: &TrafficConfig) -> Self {
        let entries = |items: &BTreeMap<String, Limits>| {
            items
                .iter()
                .map(|(name, limits)| (name.clone(), Entry::new(limits)))
                .collect()
        };
        Self {
            ip_limits: config.ip.clone(),
            ips: BTreeMap::new(),
            ip_expirations: BTreeSet::new(),
            rules: config
                .rules
                .iter()
                .map(|r| (r.clone(), Entry::new(&r.limits)))
                .collect(),
            callers: entries(&config.callers),
            group_callers: BTreeMap::new(),
            group_expirations: BTreeSet::new(),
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
    fn reclaim_ips(&mut self) {
        // Bound work under the routing lock even when all entries are active.
        reclaim(
            &mut self.state.ips,
            &mut self.state.ip_expirations,
            self.now,
        );
    }

    fn touch_ip(&mut self, ip: std::net::IpAddr) {
        touch(
            &mut self.state.ips,
            &mut self.state.ip_expirations,
            &ip,
            self.now,
        );
    }

    /// The window for `caller`: its `[traffic.callers]` entry, or for a relay
    /// caller an entry created on demand with its group's current limits.
    fn caller_entry(
        &mut self,
        caller: &str,
        group: Option<&Limits>,
    ) -> Result<Option<&mut Entry>, Limited> {
        if self.state.callers.contains_key(caller) {
            return Ok(self.state.callers.get_mut(caller));
        }
        let Some(limits) = group else {
            return Ok(None);
        };
        if !self.state.group_callers.contains_key(caller) {
            reclaim(
                &mut self.state.group_callers,
                &mut self.state.group_expirations,
                self.now,
            );
            if self.state.group_callers.len() >= MAX_GROUP_CALLERS {
                crate::metrics::traffic_hit("caller", "capacity", false);
                return Err(Limited {
                    scope: "caller",
                    kind: "capacity",
                    retry_after: None,
                });
            }
            self.state
                .group_callers
                .insert(caller.to_owned(), Entry::new(limits));
            touch(
                &mut self.state.group_callers,
                &mut self.state.group_expirations,
                &caller.to_owned(),
                self.now,
            );
        }
        let entry = self
            .state
            .group_callers
            .get_mut(caller)
            .expect("group caller entry");
        // A group edit applies to the next request without losing history.
        if &entry.limits != limits {
            entry.limits = limits.clone();
        }
        Ok(Some(entry))
    }

    fn commit_caller(&mut self, caller: &str, admission: &mut Admission) {
        let group = admission.identity.caller_limits.clone();
        let now = self.now;
        admission.caller = self
            .caller_entry(caller, group.as_ref())
            .ok()
            .flatten()
            .and_then(|entry| entry.commit(now));
        if self.state.group_callers.contains_key(caller) {
            touch(
                &mut self.state.group_callers,
                &mut self.state.group_expirations,
                &caller.to_owned(),
                self.now,
            );
        }
    }

    fn check_ip(&mut self, admission: &Admission) -> Result<(), Limited> {
        if self.state.ip_limits.is_some() {
            let ip = admission.identity.ip.ok_or(Limited {
                scope: "ip",
                kind: "capacity",
                retry_after: None,
            })?;
            if !self.state.ips.contains_key(&ip) {
                self.reclaim_ips();
                if self.state.ips.len() >= 65536 {
                    crate::metrics::traffic_hit("ip", "capacity", false);
                    return Err(Limited {
                        scope: "ip",
                        kind: "capacity",
                        retry_after: None,
                    });
                }
            }
            if let Some(entry) = self.state.ips.get_mut(&ip)
                && let Err(limit) = entry.check(self.now, "ip")
            {
                crate::metrics::traffic_hit("ip", limit.kind, false);
                return Err(limit);
            }
        }
        Ok(())
    }

    pub fn check_request(
        &mut self,
        caller: &str,
        alias: &str,
        admission: &Admission,
    ) -> Result<(), Limited> {
        if admission.request_charged {
            return self.check_rules(caller, alias, None, admission);
        }
        self.check_ip(admission)?;
        let now = self.now;
        if let Some(entry) = self.caller_entry(caller, admission.identity.caller_limits.as_ref())? {
            entry.check(now, "caller")?;
        }
        if let Some(entry) = self.state.models.get_mut(alias) {
            entry.check(self.now, "model")?;
        }
        self.check_rules(caller, alias, None, admission)?;
        Ok(())
    }
    pub fn check_upstream(
        &mut self,
        caller: &str,
        alias: &str,
        upstream: &str,
        admission: &Admission,
    ) -> Result<(), Limited> {
        self.check_rules(caller, alias, Some(upstream), admission)
    }
    fn check_rules(
        &mut self,
        caller: &str,
        alias: &str,
        upstream: Option<&str>,
        admission: &Admission,
    ) -> Result<(), Limited> {
        for (rule, entry) in &mut self.state.rules {
            if rule.upstream.is_some() == upstream.is_some()
                && rule.matches(caller, alias, upstream, &admission.identity)
                && let Err(limit) = (if admission.request_charged && upstream.is_none() {
                    Ok(())
                } else {
                    entry.check(self.now, rule.scope())
                })
                .and_then(|()| match &rule.tokens {
                    Some(limits) => entry.tokens.check(limits, self.now, rule.scope()),
                    None => Ok(()),
                })
            {
                tracing::info!(event="traffic_policy_hit", policy=%rule.id, scope=limit.scope, kind=limit.kind, shadow=rule.shadow);
                crate::metrics::traffic_hit(limit.scope, limit.kind, rule.shadow);
                if !rule.shadow {
                    return Err(limit);
                }
            }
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
    fn commit_ip(&mut self, admission: &mut Admission) {
        if let (Some(ip), Some(limits)) = (admission.identity.ip, self.state.ip_limits.as_ref()) {
            self.state
                .ips
                .entry(ip)
                .or_insert_with(|| Entry::new(limits));
        }
        admission.ip = admission
            .identity
            .ip
            .and_then(|ip| self.state.ips.get_mut(&ip))
            .and_then(|entry| entry.commit(self.now));
        if let Some(ip) = admission.identity.ip
            && self.state.ips.contains_key(&ip)
        {
            self.touch_ip(ip);
        }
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
        for (rule, entry) in &mut self.state.rules {
            if rule.matches(caller, alias, Some(upstream), &admission.identity)
                && let Some(limits) = &rule.tokens
            {
                admission.token_permits.push(entry.tokens.reserve(limits));
            }
        }
        if !admission.request_charged {
            self.commit_ip(admission);
            for (rule, entry) in &mut self.state.rules {
                if rule.upstream.is_none()
                    && rule.matches(caller, alias, None, &admission.identity)
                    && let Some(permit) = entry.commit(self.now)
                {
                    admission.rules.push(permit);
                }
            }
            self.commit_caller(caller, admission);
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
        for (rule, entry) in &mut self.state.rules {
            if rule.upstream.is_some()
                && rule.matches(caller, alias, Some(upstream), &admission.identity)
                && let Some(permit) = entry.commit(self.now)
            {
                admission.upstream_rules.push(permit);
            }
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
            websocket_events: false,
            ip: None,
            rules: Vec::new(),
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
    fn relay_group_limits_are_per_caller_and_reclaimed_when_idle() {
        let mut traffic = Traffic::new(&TrafficConfig::default());
        let group = limit(Some(1), Some(1));
        let admission = || {
            let mut admission = Admission::default();
            admission.identity.caller_limits = Some(group.clone());
            admission
        };
        let mut first = admission();
        let mut tx = traffic.transaction();
        tx.check_request("u_a", "m", &first).unwrap();
        tx.commit("u_a", "m", "u", "x", &mut first);
        let limited = tx.check_request("u_a", "m", &admission()).unwrap_err();
        assert_eq!((limited.scope, limited.kind), ("caller", "rate"));
        tx.check_request("u_b", "m", &admission()).unwrap();
        tx.check_request("plain", "m", &Admission::default())
            .unwrap();
        assert_eq!(traffic.group_callers.len(), 2);
        // Raising the group's limit applies to the next request at once.
        let mut raised = Admission::default();
        raised.identity.caller_limits = Some(limit(Some(5), Some(5)));
        traffic
            .transaction()
            .check_request("u_a", "m", &raised)
            .unwrap();
        drop(first);
        let later = Instant::now() + Duration::from_secs(61);
        reclaim(
            &mut traffic.group_callers,
            &mut traffic.group_expirations,
            later,
        );
        assert!(traffic.group_callers.is_empty());
        assert!(traffic.group_expirations.is_empty());
    }

    #[test]
    fn ip_limit_is_shared_across_callers_and_released() {
        let cfg: TrafficConfig = toml::from_str("[ip]\nmax_concurrent=1\n").unwrap();
        let mut traffic = Traffic::new(&cfg);
        let mut first = Admission::default();
        first.identity.ip = Some("192.0.2.1".parse().unwrap());
        let mut tx = traffic.transaction();
        tx.check_request("a", "m", &first).unwrap();
        tx.commit("a", "m", "u", "x", &mut first);
        let mut same = Admission::default();
        same.identity.ip = first.identity.ip;
        assert_eq!(
            traffic
                .transaction()
                .check_request("b", "m", &same)
                .unwrap_err()
                .scope,
            "ip"
        );
        let mut other = Admission::default();
        other.identity.ip = Some("192.0.2.2".parse().unwrap());
        assert!(
            traffic
                .transaction()
                .check_request("b", "m", &other)
                .is_ok()
        );
        drop(first);
        assert!(traffic.transaction().check_request("b", "m", &same).is_ok());
    }
    #[test]
    fn ip_capacity_recovers_only_expired_or_inactive_entries() {
        let limits = limit(Some(1), Some(1));
        let mut traffic = Traffic {
            ip_limits: Some(limits.clone()),
            ..Traffic::default()
        };
        let now = Instant::now();
        for i in 0..65536_u32 {
            let mut entry = Entry::new(&limits);
            entry.requests.push_back(now);
            let ip = std::net::IpAddr::V4(i.into());
            entry.ip_expiry = Some(now + Duration::from_secs(60));
            traffic.ips.insert(ip, entry);
            traffic
                .ip_expirations
                .insert((now + Duration::from_secs(60), ip));
        }
        let mut incoming = Admission::default();
        incoming.identity.ip = Some("203.0.113.1".parse().unwrap());
        assert_eq!(
            traffic
                .transaction()
                .check_request("a", "m", &incoming)
                .unwrap_err()
                .kind,
            "capacity"
        );
        for entry in traffic.ips.values_mut() {
            entry.requests.clear();
        }
        let active = traffic.ips.values_mut().next().unwrap();
        let permit = active.commit(now).unwrap();
        active.requests.clear();
        traffic.ip_expirations.clear();
        for (ip, entry) in &mut traffic.ips {
            entry.ip_expiry = Some(now - Duration::from_secs(1));
            traffic
                .ip_expirations
                .insert((now - Duration::from_secs(1), *ip));
        }
        assert!(
            traffic
                .transaction()
                .check_request("a", "m", &incoming)
                .is_ok()
        );
        assert_eq!(traffic.ips.len(), 65536 - 63);
        assert_eq!(traffic.ip_expirations.len(), traffic.ips.len());
        drop(permit);
    }

    #[test]
    fn rejected_other_scopes_do_not_allocate_or_extend_ip_entries() {
        for (policy, caller, model, expected) in [
            ("[callers.a]\nmax_concurrent=1", "a", "other", "caller"),
            ("[models.m]\nmax_concurrent=1", "other", "m", "model"),
            (
                "[[rules]]\nid='global'\nlimits={max_concurrent=1}",
                "other",
                "other",
                "global",
            ),
            (
                "[accounts.u.x]\nmax_concurrent=1",
                "other",
                "other",
                "account",
            ),
        ] {
            let cfg: TrafficConfig =
                toml::from_str(&format!("[ip]\nmax_concurrent=2\n{policy}")).unwrap();
            let mut traffic = Traffic::new(&cfg);
            let mut first = Admission::default();
            first.identity.ip = Some("192.0.2.1".parse().unwrap());
            let mut tx = traffic.transaction();
            tx.check_request("a", "m", &first).unwrap();
            tx.check_account("u", "x").unwrap();
            tx.commit("a", "m", "u", "x", &mut first);
            let original = traffic.ip_expirations.clone();
            for address in ["192.0.2.2", "192.0.2.1"] {
                let mut next = Admission::default();
                next.identity.ip = Some(address.parse().unwrap());
                let mut tx = traffic.transaction();
                let rejected = tx
                    .check_request(caller, model, &next)
                    .and_then(|()| tx.check_account("u", "x"));
                assert_eq!(rejected.unwrap_err().scope, expected);
                assert_eq!(traffic.ip_counts(), (1, 1));
                assert_eq!(traffic.ip_expirations, original);
            }
        }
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

    #[test]
    fn team_rules_aggregate_keys_and_release_on_cancel() {
        let cfg: TrafficConfig =
            toml::from_str("[[rules]]\nid='team'\nteam='shared'\nlimits={max_concurrent=1}\n")
                .unwrap();
        let mut traffic = Traffic::new(&cfg);
        let mut first = Admission::default();
        first.identity.team = Some("shared".into());
        let mut second = Admission::default();
        second.identity.team = Some("shared".into());
        let mut tx = traffic.transaction();
        tx.check_request("a", "m", &first).unwrap();
        tx.commit("a", "m", "u", "x", &mut first);
        assert_eq!(
            tx.check_request("b", "m", &second).unwrap_err().scope,
            "team"
        );
        assert!(tx.check_request("c", "m", &Admission::default()).is_ok());
        drop(first);
        tx.check_request("b", "m", &second).unwrap();
    }

    #[test]
    fn shadow_tracks_hits_without_bypassing_enforced_rules() {
        let cfg: TrafficConfig = toml::from_str("[[rules]]\nid='observe'\nshadow=true\nlimits={requests_per_minute=1}\n[[rules]]\nid='enforce'\ncaller='b'\nmodel='m'\nlimits={requests_per_minute=1}\n").unwrap();
        let mut traffic = Traffic::new(&cfg);
        for caller in ["a", "a", "b"] {
            let mut admission = Admission::default();
            let mut tx = traffic.transaction();
            tx.check_request(caller, "m", &admission).unwrap();
            tx.commit(caller, "m", "u", "x", &mut admission);
        }
        assert_eq!(
            traffic
                .transaction()
                .check_request("b", "m", &Admission::default())
                .unwrap_err()
                .scope,
            "caller_model"
        );
        assert_eq!(traffic.rules[0].1.requests.len(), 1);
    }

    #[test]
    fn upstream_rule_is_shared_across_accounts_and_retries_release() {
        let cfg: TrafficConfig =
            toml::from_str("[[rules]]\nid='upstream'\nupstream='u'\nlimits={max_concurrent=1}\n")
                .unwrap();
        let mut traffic = Traffic::new(&cfg);
        let mut first = Admission::default();
        let mut tx = traffic.transaction();
        tx.check_upstream("a", "m", "u", &first).unwrap();
        tx.commit("a", "m", "u", "x", &mut first);
        assert_eq!(
            tx.check_upstream("b", "m", "u", &Admission::default())
                .unwrap_err()
                .scope,
            "upstream"
        );
        first.release_account();
        tx.check_upstream("a", "m", "u", &first).unwrap();
        tx.commit("a", "m", "u", "y", &mut first);
        drop(first);
        tx.check_upstream("b", "m", "u", &Admission::default())
            .unwrap();
    }
}
