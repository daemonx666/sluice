mod lifecycle;
use crate::{
    capabilities::Requirements,
    config::Config,
    credential::Credential,
    routing_policy::{Choice, SessionKey, Sessions, weighted},
    traffic::{Admission, Limited, Traffic},
};
pub(crate) use lifecycle::AccountStatus;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Candidate {
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub credential: Arc<Credential>,
    pub generation: Option<String>,
    pub converted: bool,
    probe_version: u64,
    pending_session: Option<PendingSessionBinding>,
}

struct PendingSessionBinding {
    key: SessionKey,
    target: usize,
    previous: Option<(usize, String)>,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    Account,
    Upstream,
}

#[derive(Clone, Copy)]
enum Cooldown {
    Until(Instant),
    Indefinite,
}

impl Cooldown {
    fn active(self, now: Instant) -> bool {
        match self {
            Self::Until(until) => until > now,
            Self::Indefinite => true,
        }
    }

    fn longer(self, other: Self) -> Self {
        match (self, other) {
            (Self::Indefinite, _) | (_, Self::Indefinite) => Self::Indefinite,
            (Self::Until(a), Self::Until(b)) => Self::Until(a.max(b)),
        }
    }
}

struct Account {
    name: String,
    credential: Option<Arc<Credential>>,
    generation: Option<String>,
    rejected: bool,
    exhausted: bool,
    qualification_ttl: Option<Duration>,
    qualification_result: Option<(bool, Instant)>,
    probe_version: u64,
    last_probe: Option<&'static str>,
    models: Vec<String>,
    model_sample_at: Option<Instant>,
    quota_remaining: Option<f64>,
    cooldown: Option<Cooldown>,
}

struct Upstream {
    accounts: Vec<Account>,
    next: usize,
    cooldown: Option<Cooldown>,
}

#[derive(Default)]
struct State {
    upstreams: BTreeMap<String, Upstream>,
    credits: BTreeMap<String, Vec<i64>>,
    sessions: Sessions,
    traffic: Traffic,
}

pub struct Routing {
    state: Mutex<State>,
    oauth_client: Option<reqwest::Client>,
}

pub struct RouteRequest<'a> {
    pub config: &'a Config,
    pub alias: &'a str,
    pub caller: &'a str,
    pub requirements: Requirements,
    pub converted_requirements: Option<Requirements>,
    pub session: Option<SessionKey>,
    pub pinned: Option<&'a crate::response_store::StoredResponse>,
}

#[derive(Debug, PartialEq)]
pub enum NoRoute {
    Unsupported,
    ContextConflict,
    Unavailable,
    SessionCapacity,
    Traffic(Limited),
}

pub struct Decision {
    pub candidate: Result<Candidate, NoRoute>,
    pub excluded: Vec<(usize, &'static str)>,
}

// When several alternate accounts are full, expose the earliest known release.
fn remember_limit(slot: &mut Option<Limited>, limit: Limited) {
    if slot.is_none_or(|previous| limit.retry_after < previous.retry_after) {
        *slot = Some(limit);
    }
}

struct AccountSelection<'a> {
    bound: Option<&'a str>,
    shared_context: bool,
    order: Option<u64>,
}

impl Upstream {
    fn choose_account(
        &self,
        name: &str,
        selection: AccountSelection<'_>,
        now: Instant,
        tried: &HashSet<(String, String)>,
        mut has_capacity: impl FnMut(&str) -> bool,
    ) -> Result<(usize, bool), &'static str> {
        if self.cooldown.is_some_and(|c| c.active(now)) {
            return Err("upstream_cooling");
        }
        let mut available = |index: usize| {
            let account = &self.accounts[index];
            account.credential.is_some()
                && !account.rejected
                && !account.exhausted
                && account.qualified_for_request(now)
                && !account.cooldown.is_some_and(|c| c.active(now))
                && !tried
                    .iter()
                    .any(|(upstream, id)| upstream == name && id == &account.name)
                && has_capacity(&account.name)
        };
        if let Some(name) = selection.bound {
            if let Some(index) = self.accounts.iter().position(|a| a.name == name)
                && available(index)
            {
                return Ok((index, true));
            }
            if !selection.shared_context {
                return Err("bound_account_unavailable");
            }
        }
        let count = self.accounts.len();
        let start = if count == 0 {
            0
        } else {
            selection
                .order
                .map_or(self.next, |ticket| (ticket % count as u64) as usize)
        };
        for offset in 0..count {
            let index = (start + offset) % count;
            if available(index) {
                return Ok((index, false));
            }
        }
        if self.accounts.iter().all(|a| a.credential.is_none()) {
            return Err("accounts_disabled");
        }
        if self
            .accounts
            .iter()
            .all(|a| a.credential.is_none() || a.rejected)
        {
            return Err("credentials_rejected");
        }
        if self.accounts.iter().all(|account| {
            account.credential.is_none() || account.rejected || !account.qualified_for_request(now)
        }) {
            return Err("account_not_qualified");
        }
        if self.accounts.iter().any(|a| a.exhausted) {
            return Err("account_quota_exhausted");
        }
        if self
            .accounts
            .iter()
            .all(|a| a.cooldown.is_some_and(|c| c.active(now)))
        {
            Err("accounts_cooling")
        } else {
            Err("accounts_tried_or_cooling")
        }
    }
}

impl Routing {
    pub fn with_oauth_client(
        config: &Config,
        oauth_client: Option<reqwest::Client>,
    ) -> Result<Self, String> {
        let mut upstreams = BTreeMap::new();
        for (name, upstream) in &config.upstreams {
            let accounts = lifecycle::load_accounts(name, upstream, oauth_client.as_ref())?;
            upstreams.insert(
                name.clone(),
                Upstream {
                    accounts,
                    next: 0,
                    cooldown: None,
                },
            );
        }
        Ok(Self {
            state: Mutex::new(State {
                traffic: if config.distributed_traffic.is_some() {
                    Traffic::default()
                } else {
                    Traffic::new(&config.traffic)
                },
                upstreams,
                ..State::default()
            }),
            oauth_client,
        })
    }

    pub fn next(
        &self,
        request: &RouteRequest,
        tried: &HashSet<(String, String)>,
        admission: &mut Admission,
    ) -> Decision {
        self.next_with_order(request, tried, admission, None)
    }

    pub fn next_with_order(
        &self,
        request: &RouteRequest<'_>,
        tried: &HashSet<(String, String)>,
        admission: &mut Admission,
        order: Option<u64>,
    ) -> Decision {
        admission.release_account();
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let state = &mut *guard;
        let mut traffic = state.traffic.transaction();
        if let Err(limit) = traffic.check_request(request.caller, request.alias, admission) {
            return Decision {
                candidate: Err(NoRoute::Traffic(limit)),
                excluded: Vec::new(),
            };
        }
        let mut account_limit = None;
        let now = Instant::now();
        let targets = &request.config.models[request.alias];
        let mut denied = Vec::new();
        let binding = match request
            .session
            .as_ref()
            .map(|key| state.sessions.lookup(key, now))
            .transpose()
        {
            Ok(binding) => binding.flatten(),
            Err(()) => {
                return Decision {
                    candidate: Err(NoRoute::SessionCapacity),
                    excluded: denied,
                };
            }
        };

        if let Some(pin) = request.pinned {
            if pin.caller != request.caller || pin.alias != request.alias {
                return Decision {
                    candidate: Err(NoRoute::ContextConflict),
                    excluded: denied,
                };
            }
            if let Some(binding) = &binding {
                let same_owner = targets.get(binding.target).is_some_and(|target| {
                    target.upstream == pin.upstream
                        && target.model == pin.model
                        && binding.account == pin.account
                        && request
                            .config
                            .upstreams
                            .get(&target.upstream)
                            .is_some_and(|upstream| upstream.base_url == pin.base_url)
                });
                if !same_owner {
                    return Decision {
                        candidate: Err(NoRoute::ContextConflict),
                        excluded: denied,
                    };
                }
            }
        }

        let mut choices = Vec::new();
        let mut conversions = vec![false; targets.len()];
        let mut pinned = None;
        let mut compatible = false;
        let mut context_compatible = false;
        let mut owner_found = false;
        for (index, target) in targets.iter().enumerate() {
            if let Some(pin) = request.pinned
                && (target.upstream != pin.upstream
                    || target.model != pin.model
                    || request.config.upstreams[&target.upstream].base_url != pin.base_url)
            {
                denied.push((index, "response_owner_incompatible"));
                continue;
            }
            owner_found = true;
            let profile = request.config.upstreams[&target.upstream]
                .models
                .get(&target.model);
            if let Some(reason) = request.requirements.mismatch_optional(profile) {
                if target.convert_from == Some(request.requirements.protocol())
                    && request
                        .converted_requirements
                        .as_ref()
                        .is_some_and(|requirements| {
                            requirements.mismatch_optional(profile).is_none()
                        })
                {
                    conversions[index] = true;
                } else {
                    denied.push((
                        index,
                        if target.convert_from == Some(request.requirements.protocol())
                            && request.converted_requirements.is_none()
                        {
                            "unsupported_protocol_conversion"
                        } else {
                            reason
                        },
                    ));
                    continue;
                }
            }
            compatible = true;
            let same_target = binding.as_ref().is_some_and(|b| b.target == index);
            let shared_context = binding.as_ref().is_some_and(|b| {
                target.context_group.is_some()
                    && target.context_group == targets[b.target].context_group
            });
            if binding.is_some() && !same_target && !shared_context && request.pinned.is_none() {
                denied.push((index, "session_context_incompatible"));
                continue;
            }
            context_compatible = true;
            if let Err(limit) =
                traffic.check_upstream(request.caller, request.alias, &target.upstream, admission)
            {
                remember_limit(&mut account_limit, limit);
                denied.push((index, limit.code()));
                continue;
            }
            let pool = &state.upstreams[&target.upstream];
            let bound = request.pinned.map(|pin| pin.account.as_str()).or_else(|| {
                binding
                    .as_ref()
                    .filter(|_| same_target)
                    .map(|b| b.account.as_str())
            });
            let mut blocked = None;
            let selection = pool.choose_account(
                &target.upstream,
                AccountSelection {
                    bound,
                    shared_context: shared_context && request.pinned.is_none(),
                    order,
                },
                now,
                tried,
                |account| {
                    if let Err(limit) = traffic.check_account(&target.upstream, account) {
                        remember_limit(&mut blocked, limit);
                        return false;
                    }
                    true
                },
            );
            let (account, affinity_hit) = match selection {
                Ok(selected) => selected,
                Err(reason) => {
                    if let Some(limit) = blocked {
                        remember_limit(&mut account_limit, limit);
                        denied.push((index, limit.code()));
                    } else {
                        denied.push((index, reason));
                    }
                    continue;
                }
            };
            let choice = Choice {
                target: index,
                account,
                priority: target.priority.map_or(index, usize::from),
                weight: target.weight.get(),
            };
            if affinity_hit {
                pinned = Some(choice);
            }
            choices.push(choice);
        }
        if choices.is_empty() {
            let cause = if !owner_found {
                NoRoute::Unavailable
            } else if !compatible {
                NoRoute::Unsupported
            } else if !context_compatible {
                NoRoute::ContextConflict
            } else if let Some(limit) = account_limit {
                NoRoute::Traffic(limit)
            } else {
                NoRoute::Unavailable
            };
            return Decision {
                candidate: Err(cause),
                excluded: denied,
            };
        }
        let selected = pinned.unwrap_or_else(|| {
            if choices.iter().any(|choice| !conversions[choice.target]) {
                choices.retain(|choice| !conversions[choice.target]);
            }
            let credits = state
                .credits
                .entry(request.alias.to_owned())
                .or_insert_with(|| vec![0; targets.len()]);
            weighted(&choices, credits)
        });
        let target = &targets[selected.target];
        let pool = state
            .upstreams
            .get_mut(&target.upstream)
            .expect("validated upstream");
        if pinned.is_none() {
            pool.next = (selected.account + 1) % pool.accounts.len();
        }
        let account = &pool.accounts[selected.account];
        let mut candidate = account
            .candidate(&target.upstream, &target.model)
            .expect("eligible account has credentials");
        candidate.converted = conversions[selected.target];
        traffic.commit(
            request.caller,
            request.alias,
            &candidate.upstream,
            &candidate.account,
            admission,
        );
        if let Some(key) = &request.session {
            if request.config.distributed_traffic.is_some() {
                candidate.pending_session = Some(PendingSessionBinding {
                    key: key.clone(),
                    target: selected.target,
                    previous: binding.as_ref().map(|b| (b.target, b.account.clone())),
                });
            } else {
                state
                    .sessions
                    .bind(key, selected.target, &candidate.account, now);
            }
        }
        Decision {
            candidate: Ok(candidate),
            excluded: denied,
        }
    }

    pub fn confirm_session(&self, candidate: &Candidate) -> Result<(), NoRoute> {
        let Some(pending) = &candidate.pending_session else {
            return Ok(());
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let current = state
            .sessions
            .lookup(&pending.key, now)
            .map_err(|_| NoRoute::SessionCapacity)?;
        let current = current.as_ref().map(|b| (b.target, b.account.as_str()));
        let previous = pending
            .previous
            .as_ref()
            .map(|(target, account)| (*target, account.as_str()));
        let selected = Some((pending.target, candidate.account.as_str()));
        if current != previous && current != selected {
            return Err(NoRoute::ContextConflict);
        }
        state
            .sessions
            .bind(&pending.key, pending.target, &candidate.account, now);
        Ok(())
    }

    pub fn backoff(&self, candidate: &Candidate, scope: Scope, duration: Option<Duration>) -> bool {
        let now = Instant::now();
        let cooldown = duration
            .and_then(|d| now.checked_add(d))
            .map_or(Cooldown::Indefinite, Cooldown::Until);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(upstream) = state.upstreams.get_mut(&candidate.upstream) else {
            return false;
        };
        let Some(account) = upstream.accounts.iter_mut().find(|a| a.matches(candidate)) else {
            return false;
        };
        account.probe_version = account.probe_version.wrapping_add(1);
        if matches!(scope, Scope::Account) && duration.is_none() {
            if !account.rejected {
                tracing::warn!(event="account_alert", upstream=%candidate.upstream, account=%candidate.account,
                    outcome="rejected", source="request");
            }
            account.rejected = true;
            return true;
        }
        let slot = match scope {
            Scope::Upstream => &mut upstream.cooldown,
            Scope::Account => &mut account.cooldown,
        };
        *slot = Some(slot.map_or(cooldown, |previous| previous.longer(cooldown)));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (Routing, Config) {
        let config: Config = toml::from_str(
            r#"
listen = "127.0.0.1:3000"
[models]
chat = [{ upstream = "first", model = "m1" }, { upstream = "second", model = "m2" }]
[upstreams.first]
base_url = "https://first.example/v1/"
accounts = { a = "unused", b = "unused" }
[upstreams.second]
base_url = "https://second.example/v1"
accounts = { c = "unused" }
"#,
        )
        .unwrap();
        let upstreams = config
            .upstreams
            .iter()
            .map(|(name, upstream)| {
                (
                    name.clone(),
                    Upstream {
                        accounts: upstream
                            .accounts
                            .keys()
                            .map(|name| {
                                Account::new(name, Some(Arc::new(Credential::fixture_bearer())))
                            })
                            .collect(),
                        next: 0,
                        cooldown: None,
                    },
                )
            })
            .collect();
        (
            Routing {
                state: Mutex::new(State {
                    upstreams,
                    ..State::default()
                }),
                oauth_client: None,
            },
            config,
        )
    }

    fn plain(config: &Config) -> RouteRequest<'_> {
        RouteRequest {
            config,
            alias: "chat",
            caller: "team",
            requirements: Requirements::chat(&serde_json::json!({"messages":[]}), false),
            session: None,
            pinned: None,
            converted_requirements: None,
        }
    }

    #[test]
    fn response_owner_pins_account_and_never_fails_over() {
        let (routing, mut config) = fixture();
        let pin = crate::response_store::StoredResponse {
            public_id: "public".into(),
            upstream_id: "remote".into(),
            caller: "team".into(),
            alias: "chat".into(),
            upstream: "first".into(),
            account: "b".into(),
            model: "m1".into(),
            base_url: "https://first.example/v1/".into(),
        };
        let mut route = plain(&config);
        route.pinned = Some(&pin);
        let selected = routing
            .next(&route, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(
            (&*selected.upstream, &*selected.account, &*selected.model),
            ("first", "b", "m1")
        );
        let tried = [("first".to_string(), "b".to_string())]
            .into_iter()
            .collect();
        assert!(matches!(
            routing
                .next(&route, &tried, &mut Admission::default())
                .candidate,
            Err(NoRoute::Unavailable)
        ));
        config.upstreams.get_mut("first").unwrap().base_url = "https://changed.example".into();
        let mut changed = plain(&config);
        changed.pinned = Some(&pin);
        assert!(matches!(
            routing
                .next(&changed, &HashSet::new(), &mut Admission::default())
                .candidate,
            Err(NoRoute::Unavailable)
        ));
    }

    #[test]
    fn response_owner_conflicts_with_existing_session_binding() {
        let (routing, config) = fixture();
        let key = SessionKey::new("team", "chat", "session");
        routing
            .state
            .lock()
            .unwrap()
            .sessions
            .bind(&key, 0, "a", Instant::now());
        let pin = crate::response_store::StoredResponse {
            public_id: "public".into(),
            upstream_id: "remote".into(),
            caller: "team".into(),
            alias: "chat".into(),
            upstream: "first".into(),
            account: "b".into(),
            model: "m1".into(),
            base_url: "https://first.example/v1/".into(),
        };
        let mut route = plain(&config);
        route.pinned = Some(&pin);
        route.session = Some(key);
        assert!(matches!(
            routing
                .next(&route, &HashSet::new(), &mut Admission::default())
                .candidate,
            Err(NoRoute::ContextConflict)
        ));
    }

    #[test]
    fn late_probe_cannot_clear_a_new_passive_rejection() {
        let (routing, config) = fixture();
        let selected = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        let snapshot = routing.probe_candidates("first").remove(0);
        routing.backoff(&selected, Scope::Account, None);
        routing.apply_probe(
            &snapshot,
            crate::probe::ProbeResult::Healthy {
                models: vec!["m1".into()],
                remaining: Some(2.0),
                qualified: None,
            },
        );
        assert!(!routing.probe_current(&snapshot));
        assert!(!routing.dispatchable(&selected));
        let alternate = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_ne!(alternate.account, selected.account);
    }

    #[test]
    fn temporary_probe_error_preserves_last_confirmed_zero_quota() {
        let (routing, _) = fixture();
        let selected = routing.probe_candidates("first").remove(0);
        routing.apply_probe(
            &selected,
            crate::probe::ProbeResult::Exhausted {
                models: vec![],
                qualified: None,
            },
        );
        let snapshot = routing.probe_candidates("first").remove(0);
        routing.apply_probe(&snapshot, crate::probe::ProbeResult::Temporary);
        assert!(!routing.dispatchable(&selected));
        let fresh = routing.probe_candidates("first").remove(0);
        routing.apply_probe(
            &fresh,
            crate::probe::ProbeResult::Healthy {
                models: vec![],
                remaining: Some(1.0),
                qualified: None,
            },
        );
        assert!(routing.dispatchable(&selected));
    }

    #[test]
    fn round_robins_accounts_and_respects_tried() {
        let (routing, config) = fixture();
        let request = plain(&config);
        let tried = HashSet::new();
        let a = routing
            .next(&request, &tried, &mut Admission::default())
            .candidate
            .unwrap();
        let b = routing
            .next(&request, &tried, &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!((&*a.upstream, &*a.account, &*a.model), ("first", "a", "m1"));
        assert_eq!(b.account, "b");
        assert_eq!(
            routing
                .next(&request, &tried, &mut Admission::default())
                .candidate
                .unwrap()
                .account,
            "a"
        );
        let tried = HashSet::from([("first".into(), "a".into()), ("first".into(), "b".into())]);
        assert_eq!(
            routing
                .next(&request, &tried, &mut Admission::default())
                .candidate
                .unwrap()
                .upstream,
            "second"
        );
    }

    #[test]
    fn cooldowns_keep_longer_and_fall_through_upstreams() {
        let (routing, config) = fixture();
        let request = plain(&config);
        let tried = HashSet::new();
        let a = routing
            .next(&request, &tried, &mut Admission::default())
            .candidate
            .unwrap();
        routing.backoff(&a, Scope::Account, None);
        routing.backoff(&a, Scope::Account, Some(Duration::ZERO));
        let b = routing
            .next(&request, &tried, &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(b.account, "b");
        routing.backoff(&b, Scope::Upstream, Some(Duration::from_secs(60)));
        routing.backoff(&b, Scope::Upstream, Some(Duration::ZERO));
        let c = routing
            .next(&request, &tried, &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(
            (&*c.upstream, &*c.account, &*c.model),
            ("second", "c", "m2")
        );
        routing.backoff(&c, Scope::Account, Some(Duration::ZERO));
        assert_eq!(
            routing
                .next(&request, &tried, &mut Admission::default())
                .candidate
                .unwrap()
                .account,
            "c"
        );
        routing.backoff(&c, Scope::Upstream, None);
        assert!(
            routing
                .next(&request, &tried, &mut Admission::default())
                .candidate
                .is_err()
        );
    }
    #[test]
    fn explicit_account_order_is_stable_and_respects_pins() {
        let (routing, config) = fixture();
        let route = plain(&config);
        let select = |order, tried: &HashSet<(String, String)>| {
            routing
                .next_with_order(&route, tried, &mut Admission::default(), Some(order))
                .candidate
                .unwrap()
                .account
        };
        assert_eq!(select(0, &HashSet::new()), "a");
        assert_eq!(select(1, &HashSet::new()), "b");
        assert_eq!(select(2, &HashSet::new()), "a");
        let tried = [("first".to_string(), "b".to_string())]
            .into_iter()
            .collect();
        assert_eq!(select(1, &tried), "a");
        let key = SessionKey::new("team", "chat", "ordered-session");
        routing
            .state
            .lock()
            .unwrap()
            .sessions
            .bind(&key, 0, "b", Instant::now());
        let mut pinned = plain(&config);
        pinned.session = Some(key);
        let chosen = routing
            .next_with_order(&pinned, &HashSet::new(), &mut Admission::default(), Some(0))
            .candidate
            .unwrap();
        assert_eq!(chosen.account, "b");
    }

    #[test]
    fn backoff_rejects_old_credential_candidate() {
        let (routing, config) = fixture();
        let old = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        {
            let mut state = routing.state.lock().unwrap();
            let account = state
                .upstreams
                .get_mut(&old.upstream)
                .unwrap()
                .accounts
                .iter_mut()
                .find(|a| a.name == old.account)
                .unwrap();
            account.credential = Some(Arc::new(Credential::fixture_bearer()));
        }
        assert!(!routing.backoff(&old, Scope::Account, Some(Duration::from_secs(5))));
        let current = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert!(routing.backoff(&current, Scope::Account, Some(Duration::from_secs(5))));
    }

    #[test]
    fn distributed_session_binds_after_confirmation_and_rejects_conflicts() {
        let (routing, mut config) = fixture();
        config.distributed_traffic = Some(crate::distributed_traffic::DistributedConfig {
            url_env: "REDIS_URL".into(),
            namespace: "test".into(),
            node_id: None,
        });
        let key = SessionKey::new("team", "chat", "concurrent");
        let mut route = plain(&config);
        route.session = Some(key.clone());
        let a = routing
            .next_with_order(&route, &HashSet::new(), &mut Admission::default(), Some(0))
            .candidate
            .unwrap();
        let b = routing
            .next_with_order(&route, &HashSet::new(), &mut Admission::default(), Some(1))
            .candidate
            .unwrap();
        assert_eq!(a.account, "a");
        assert_eq!(b.account, "b");
        assert!(
            routing
                .state
                .lock()
                .unwrap()
                .sessions
                .lookup(&key, Instant::now())
                .unwrap()
                .is_none()
        );
        assert!(routing.confirm_session(&b).is_ok());
        assert!(matches!(
            routing.confirm_session(&a),
            Err(NoRoute::ContextConflict)
        ));
        assert!(routing.confirm_session(&b).is_ok());
    }
    #[test]
    fn probe_candidate_with_old_generation_is_stale() {
        let (routing, config) = fixture();
        {
            let mut state = routing.state.lock().unwrap();
            state.upstreams.get_mut("first").unwrap().accounts[0].generation = Some("v1".into());
        }
        let old = routing
            .next_with_order(
                &plain(&config),
                &HashSet::new(),
                &mut Admission::default(),
                Some(0),
            )
            .candidate
            .unwrap();
        assert_eq!(old.generation.as_deref(), Some("v1"));
        {
            let mut state = routing.state.lock().unwrap();
            state.upstreams.get_mut("first").unwrap().accounts[0].generation = Some("v2".into());
        }
        assert!(!routing.apply_probe(
            &old,
            crate::probe::ProbeResult::Healthy {
                models: vec![],
                remaining: None,
                qualified: None,
            }
        ));
    }
}
