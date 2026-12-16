mod lifecycle;
use crate::{
    capabilities::{Protocol, Requirements},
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
    pub epoch: u64,
    pub model: String,
    pub credential: Arc<Credential>,
    pub generation: Option<String>,
    pub converted: Option<Protocol>,
    pub revision: String,
    probe_version: u64,
    pending_session: Option<PendingSessionBinding>,
    pub(crate) scheduler_guard: Option<crate::scheduler::Guard>,
}

struct PendingSessionBinding {
    key: SessionKey,
    target: usize,
    previous: Option<crate::routing_policy::Binding>,
    catalog: Option<Arc<crate::gateway::CatalogSnapshot>>,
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
    epoch: u64,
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
    exploration: BTreeMap<String, u64>,
    sessions: Sessions,
    traffic: Traffic,
    canaries: BTreeMap<String, Vec<Option<crate::config::Canary>>>,
    revision: String,
    scheduler: crate::scheduler::Scheduler,
}

pub struct Routing {
    state: Mutex<State>,
    oauth_client: Option<reqwest::Client>,
}

pub struct RouteRequest<'a> {
    pub config: &'a Config,
    pub catalog: Option<&'a Arc<crate::gateway::CatalogSnapshot>>,
    pub alias: &'a str,
    pub caller: &'a str,
    pub requirements: Requirements,
    pub converted_requirements: BTreeMap<Protocol, Requirements>,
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
    pub revision: String,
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
    rank: bool,
    latency: bool,
    avoid_penalty: bool,
}

struct AccountChoice {
    load: usize,
    latency: Option<(usize, f64)>,
    affinity: bool,
    penalized: bool,
}

impl Upstream {
    fn choose_account(
        &self,
        name: &str,
        selection: AccountSelection<'_>,
        now: Instant,
        tried: &HashSet<(String, String)>,
        mut has_capacity: impl FnMut(&str) -> bool,
        mut score: impl FnMut(&Account) -> (f64, Option<f64>, bool),
    ) -> Result<AccountChoice, &'static str> {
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
                return Ok(AccountChoice {
                    load: index,
                    latency: None,
                    affinity: true,
                    penalized: false,
                });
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
        let mut best = None;
        let mut best_latency = None;
        let mut missing_latency = false;
        let mut has_healthy = false;
        for offset in 0..count {
            let index = (start + offset) % count;
            if available(index) {
                if !selection.rank {
                    return Ok(AccountChoice {
                        load: index,
                        latency: None,
                        affinity: false,
                        penalized: false,
                    });
                }
                let (value, latency, penalized) = score(&self.accounts[index]);
                if selection.avoid_penalty {
                    if penalized && has_healthy {
                        continue;
                    }
                    if !penalized && !has_healthy {
                        best = None;
                        best_latency = None;
                        missing_latency = false;
                        has_healthy = true;
                    }
                }
                if best.is_none_or(|(_, previous)| value < previous) {
                    best = Some((index, value));
                }
                if selection.latency {
                    match latency {
                        Some(value)
                            if best_latency.is_none_or(|(_, previous)| value < previous) =>
                        {
                            best_latency = Some((index, value));
                        }
                        None => missing_latency = true,
                        Some(_) => {}
                    }
                }
            }
        }
        if let Some((index, _)) = best {
            return Ok(AccountChoice {
                load: index,
                latency: if missing_latency { None } else { best_latency },
                affinity: false,
                penalized: selection.avoid_penalty && !has_healthy,
            });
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
    pub(crate) fn scheduler_status(&self) -> serde_json::Value {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .scheduler
            .status()
    }
    pub(crate) fn sweep_catalogs(&self, live_revisions: Option<&HashSet<String>>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.sessions.sweep(Instant::now());
        if let Some(live) = live_revisions {
            state.credits.retain(|key, _| {
                key.split_once('\0')
                    .is_some_and(|(revision, _)| live.contains(revision))
            });
            state.exploration.retain(|key, _| {
                key.split_once('\0')
                    .is_some_and(|(revision, _)| live.contains(revision))
            });
        }
    }

    pub(crate) fn session_catalog(
        &self,
        key: &SessionKey,
    ) -> Result<Option<Arc<crate::gateway::CatalogSnapshot>>, ()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(state
            .sessions
            .lookup(key, Instant::now())?
            .and_then(|binding| binding.catalog))
    }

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
        let revision = request.catalog.map_or_else(
            || state.revision.clone(),
            |catalog| catalog.revision.clone(),
        );
        let mut unmetered = Traffic::default();
        let websocket_events = request.config.traffic.websocket_events
            && matches!(
                request.requirements.protocol(),
                crate::capabilities::Protocol::Realtime
                    | crate::capabilities::Protocol::ResponsesWebSocket
            );
        let mut traffic = if websocket_events {
            unmetered.transaction()
        } else {
            state.traffic.transaction()
        };
        if let Err(limit) = traffic.check_request(request.caller, request.alias, admission) {
            return Decision {
                candidate: Err(NoRoute::Traffic(limit)),
                excluded: Vec::new(),
                revision,
            };
        }
        let mut account_limit = None;
        let now = Instant::now();
        let targets = &request.config.models[request.alias];
        let configured_strategy = request
            .config
            .routing_strategies
            .get(request.alias)
            .copied()
            .unwrap_or_default();
        let mut strategy = configured_strategy;
        if !state.scheduler.prepare() {
            strategy = crate::routing_policy::Strategy::Weighted;
            crate::metrics::scheduler_fallback("capacity");
        } else if strategy == crate::routing_policy::Strategy::Latency
            && (!request.requirements.streaming()
                || !matches!(
                    request.requirements.protocol(),
                    crate::capabilities::Protocol::ChatCompletions
                        | crate::capabilities::Protocol::Responses
                        | crate::capabilities::Protocol::Messages
                        | crate::capabilities::Protocol::Gemini
                        | crate::capabilities::Protocol::BedrockConverse
                ))
        {
            strategy = crate::routing_policy::Strategy::LeastInflight;
            crate::metrics::scheduler_fallback("unsupported_signal");
        }
        let mut avoid_penalty = strategy == crate::routing_policy::Strategy::Latency;
        let key = format!("{revision}\0{}", request.alias);
        let exploring = if strategy == crate::routing_policy::Strategy::Latency {
            if !state.exploration.contains_key(&key) && state.exploration.len() >= 16_384 {
                strategy = crate::routing_policy::Strategy::Weighted;
                avoid_penalty = false;
                crate::metrics::scheduler_fallback("exploration_capacity");
                false
            } else {
                crate::scheduler::explore(state.exploration.entry(key).or_default())
            }
        } else {
            false
        };
        if exploring {
            strategy = crate::routing_policy::Strategy::Weighted;
            crate::metrics::scheduler_fallback("exploration");
        }
        crate::metrics::scheduler_choice(match configured_strategy {
            crate::routing_policy::Strategy::Weighted => "weighted",
            crate::routing_policy::Strategy::LeastInflight => "least_inflight",
            crate::routing_policy::Strategy::Latency => "latency",
        });
        let canaries = if request.catalog.is_some() {
            targets
                .iter()
                .map(|target| target.canary.clone())
                .collect::<Vec<_>>()
        } else {
            state.canaries[request.alias].clone()
        };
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
                    revision,
                };
            }
        };

        if binding
            .as_ref()
            .and_then(|binding| binding.catalog.as_ref())
            .is_some_and(|bound| {
                request
                    .catalog
                    .is_none_or(|catalog| !Arc::ptr_eq(bound, catalog))
            })
        {
            return Decision {
                candidate: Err(NoRoute::ContextConflict),
                excluded: denied,
                revision,
            };
        }

        if let Some(pin) = request.pinned {
            if pin.caller != request.caller || pin.alias != request.alias {
                return Decision {
                    candidate: Err(NoRoute::ContextConflict),
                    excluded: denied,
                    revision,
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
                        revision,
                    };
                }
            }
        }

        let mut choices = Vec::new();
        let mut conversions = vec![None; targets.len()];
        let mut latency_accounts = vec![None; targets.len()];
        let mut penalized_accounts = vec![false; targets.len()];
        let mut pinned = None;
        let mut compatible = false;
        let mut context_compatible = false;
        let mut owner_found = false;
        for (index, target) in targets.iter().enumerate() {
            if binding.is_none()
                && request.pinned.is_none()
                && let Some(canary) = &canaries[index]
            {
                let identity = &admission.identity;
                let audience = (canary.teams.is_empty() && canary.keys.is_empty())
                    || identity
                        .team
                        .as_ref()
                        .is_some_and(|team| canary.teams.contains(team))
                    || canary.keys.contains(&identity.key);
                let bucket = request.session.as_ref().map_or_else(
                    || crate::routing_policy::canary_bucket(&identity.key, request.alias, None),
                    |session| session.canary_bucket(&identity.key),
                );
                if !audience || bucket >= canary.percent {
                    denied.push((index, "canary_not_selected"));
                    continue;
                }
            }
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
                let destination = target.conversion_destination();
                if target.convert_from == Some(request.requirements.protocol())
                    && destination
                        .and_then(|destination| request.converted_requirements.get(&destination))
                        .is_some_and(|requirements| {
                            requirements.mismatch_optional(profile).is_none()
                        })
                {
                    conversions[index] = destination;
                } else {
                    denied.push((
                        index,
                        if target.convert_from == Some(request.requirements.protocol())
                            && destination.is_none_or(|destination| {
                                !request.converted_requirements.contains_key(&destination)
                            })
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
                    rank: strategy != crate::routing_policy::Strategy::Weighted || avoid_penalty,
                    latency: strategy == crate::routing_policy::Strategy::Latency,
                    avoid_penalty,
                },
                now,
                tried,
                |account| {
                    if conversions[index].is_some()
                        && pool
                            .accounts
                            .iter()
                            .find(|candidate| candidate.name == account)
                            .and_then(|candidate| candidate.credential.as_ref())
                            .is_some_and(|credential| credential.is_aws())
                    {
                        return false;
                    }
                    if let Err(limit) = traffic.check_account(&target.upstream, account) {
                        remember_limit(&mut blocked, limit);
                        return false;
                    }
                    true
                },
                |account| {
                    let active = state.scheduler.active(&target.upstream, &account.name) as f64;
                    let protocol = conversions[index].unwrap_or(request.requirements.protocol());
                    let latency = if strategy == crate::routing_policy::Strategy::Latency {
                        state
                            .scheduler
                            .latency(
                                &target.upstream,
                                &account.name,
                                account.epoch,
                                &target.model,
                                protocol,
                            )
                            .map(|value| (active + 1.0) * value)
                    } else {
                        None
                    };
                    let penalized = avoid_penalty
                        && state.scheduler.penalized(
                            &target.upstream,
                            &account.name,
                            account.epoch,
                            &target.model,
                            protocol,
                        );
                    (
                        if strategy == crate::routing_policy::Strategy::Weighted {
                            0.0
                        } else {
                            active
                        },
                        latency,
                        penalized,
                    )
                },
            );
            let selected_account = match selection {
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
            latency_accounts[index] = selected_account.latency;
            penalized_accounts[index] = selected_account.penalized;
            let choice = Choice {
                target: index,
                account: selected_account.load,
                priority: target.priority.map_or(index, usize::from),
                weight: target.weight.get(),
            };
            if selected_account.affinity {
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
                revision,
            };
        }
        let selected = pinned.unwrap_or_else(|| {
            if choices
                .iter()
                .any(|choice| conversions[choice.target].is_none())
            {
                choices.retain(|choice| conversions[choice.target].is_none());
            }
            if binding.is_none()
                && request.pinned.is_none()
                && choices
                    .iter()
                    .any(|choice| canaries[choice.target].is_some())
            {
                choices.retain(|choice| canaries[choice.target].is_some());
            }
            // Deduplicate native declarations after applying canary eligibility.
            let mut native_best = BTreeMap::new();
            for choice in &choices {
                if conversions[choice.target].is_none() {
                    let target = &targets[choice.target];
                    let key = (&target.upstream, &target.model);
                    let rank = (
                        target.convert_from.is_some(),
                        choice.priority,
                        choice.target,
                    );
                    native_best
                        .entry(key)
                        .and_modify(|best| {
                            if rank < *best {
                                *best = rank;
                            }
                        })
                        .or_insert(rank);
                }
            }
            choices.retain(|choice| {
                if conversions[choice.target].is_some() {
                    return true;
                }
                let target = &targets[choice.target];
                native_best
                    .get(&(&target.upstream, &target.model))
                    .is_some_and(|best| best.2 == choice.target)
            });
            if strategy != crate::routing_policy::Strategy::Weighted || avoid_penalty {
                let best_priority = choices
                    .iter()
                    .map(|choice| choice.priority)
                    .min()
                    .expect("choices");
                choices.retain(|choice| choice.priority == best_priority);
                if avoid_penalty
                    && choices
                        .iter()
                        .any(|choice| !penalized_accounts[choice.target])
                {
                    choices.retain(|choice| !penalized_accounts[choice.target]);
                }
            }
            if strategy != crate::routing_policy::Strategy::Weighted {
                let use_latency = strategy == crate::routing_policy::Strategy::Latency
                    && choices
                        .iter()
                        .all(|choice| latency_accounts[choice.target].is_some());
                if strategy == crate::routing_policy::Strategy::Latency && !use_latency {
                    crate::metrics::scheduler_fallback("cold_or_expired");
                }
                if use_latency {
                    for choice in &mut choices {
                        choice.account = latency_accounts[choice.target].expect("valid sample").0;
                    }
                }
                let score = |choice: &Choice| {
                    let target = &targets[choice.target];
                    let account = &state.upstreams[&target.upstream].accounts[choice.account];
                    let active = state.scheduler.active(&target.upstream, &account.name) as f64;
                    let weight = f64::from(choice.weight);
                    if use_latency {
                        latency_accounts[choice.target].expect("valid sample").1 / weight
                    } else {
                        active / weight
                    }
                };
                let best = choices.iter().map(score).fold(f64::INFINITY, f64::min);
                choices.retain(|choice| (score(choice) - best).abs() < f64::EPSILON);
            }
            let credits = state
                .credits
                .entry(format!("{revision}\0{}", request.alias))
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
        let epoch = account.epoch;
        let mut candidate = account
            .candidate(&target.upstream, &target.model)
            .expect("eligible account has credentials");
        candidate.converted = conversions[selected.target];
        candidate.revision.clone_from(&revision);
        let protocol = candidate
            .converted
            .unwrap_or(request.requirements.protocol());
        let sample_enabled = request.requirements.streaming()
            && matches!(
                protocol,
                crate::capabilities::Protocol::ChatCompletions
                    | crate::capabilities::Protocol::Responses
                    | crate::capabilities::Protocol::Messages
                    | crate::capabilities::Protocol::Gemini
                    | crate::capabilities::Protocol::BedrockConverse
            );
        candidate.scheduler_guard = state.scheduler.reserve(
            &candidate.upstream,
            &candidate.account,
            epoch,
            &candidate.model,
            protocol,
            sample_enabled,
        );
        if candidate.scheduler_guard.is_none() {
            crate::metrics::scheduler_fallback("capacity");
        }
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
                    previous: binding.clone(),
                    catalog: request.catalog.cloned(),
                });
            } else {
                state.sessions.bind_catalog(
                    key,
                    selected.target,
                    &candidate.account,
                    now,
                    request.catalog.cloned(),
                );
            }
        }
        Decision {
            candidate: Ok(candidate),
            excluded: denied,
            revision,
        }
    }

    /// Admits one request that has no model or account (business MCP calls)
    /// against the local caller, IP and identity-rule limits.
    pub fn admit_request(&self, caller: &str, admission: &mut Admission) -> Result<(), Limited> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut traffic = state.traffic.transaction();
        traffic.check_protocol_request(caller, admission)?;
        traffic.commit_protocol_request(caller, admission);
        Ok(())
    }

    pub fn admit_fixed(
        &self,
        caller: &str,
        alias: &str,
        candidate: &Candidate,
        admission: &mut Admission,
    ) -> Result<(), Limited> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut traffic = state.traffic.transaction();
        traffic.check_request(caller, alias, admission)?;
        traffic.check_upstream(caller, alias, &candidate.upstream, admission)?;
        traffic.check_account(&candidate.upstream, &candidate.account)?;
        traffic.commit(
            caller,
            alias,
            &candidate.upstream,
            &candidate.account,
            admission,
        );
        Ok(())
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
        let same_catalog =
            |a: Option<&Arc<crate::gateway::CatalogSnapshot>>,
             b: Option<&Arc<crate::gateway::CatalogSnapshot>>| match (a, b) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            };
        let previous_matches = match (&current, &pending.previous) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.target == b.target
                    && a.account == b.account
                    && same_catalog(a.catalog.as_ref(), b.catalog.as_ref())
            }
            _ => false,
        };
        let selected_matches = current.as_ref().is_some_and(|binding| {
            binding.target == pending.target
                && binding.account == candidate.account
                && same_catalog(binding.catalog.as_ref(), pending.catalog.as_ref())
        });
        if !previous_matches && !selected_matches {
            return Err(NoRoute::ContextConflict);
        }
        state.sessions.bind_catalog(
            &pending.key,
            pending.target,
            &candidate.account,
            now,
            pending.catalog.clone(),
        );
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
            catalog: None,
            alias: "chat",
            caller: "team",
            requirements: Requirements::chat(&serde_json::json!({"messages":[]}), false),
            session: None,
            pinned: None,
            converted_requirements: BTreeMap::new(),
        }
    }

    #[test]
    fn fixed_admission_enforces_concurrency_and_releases_on_drop() {
        let (routing, mut config) = fixture();
        config.traffic = toml::from_str("[models.chat]\nmax_concurrent = 1\n").unwrap();
        routing.state.lock().unwrap().traffic = Traffic::new(&config.traffic);
        let candidate = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        let mut first = Admission::default();
        routing
            .admit_fixed("team", "chat", &candidate, &mut first)
            .unwrap();
        let mut second = Admission::default();
        assert_eq!(
            routing
                .admit_fixed("team", "chat", &candidate, &mut second)
                .unwrap_err()
                .kind,
            "concurrency"
        );
        drop(first);
        assert!(
            routing
                .admit_fixed("team", "chat", &candidate, &mut second)
                .is_ok()
        );
    }

    #[test]
    fn fixed_admission_applies_all_identity_rule_scopes() {
        let (routing, config) = fixture();
        let candidate = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        let selectors = [
            ("global", String::new()),
            ("team", "team='team-one'\n".into()),
            ("member", "team='team-one'\nmember='member-one'\n".into()),
            ("key", "key='key-one'\n".into()),
            ("caller_model", "caller='team'\nmodel='chat'\n".into()),
            ("key_model", "key='key-one'\nmodel='chat'\n".into()),
            ("model", "model='chat'\n".into()),
            ("upstream", format!("upstream='{}'\n", candidate.upstream)),
        ];
        for (scope, selector) in selectors {
            let config: crate::traffic::TrafficConfig = toml::from_str(&format!(
                "[[rules]]\nid='limit'\n{selector}limits={{max_concurrent=1}}\n"
            ))
            .unwrap();
            routing.state.lock().unwrap().traffic = Traffic::new(&config);
            let identity = crate::traffic::Identity {
                ip: None,
                team: Some("team-one".into()),
                member: Some("member-one".into()),
                key: "key-one".into(),
                caller_limits: None,
            };
            let mut first = Admission::default();
            first.identity = identity.clone();
            routing
                .admit_fixed("team", "chat", &candidate, &mut first)
                .unwrap();
            let mut second = Admission::default();
            second.identity = identity;
            let limit = routing
                .admit_fixed("team", "chat", &candidate, &mut second)
                .unwrap_err();
            assert_eq!((limit.scope, limit.kind), (scope, "concurrency"));
            drop(first);
        }
    }

    #[test]
    fn websocket_event_mode_is_opt_in() {
        let defaults: crate::traffic::TrafficConfig = toml::from_str("").unwrap();
        let enabled: crate::traffic::TrafficConfig =
            toml::from_str("websocket_events = true").unwrap();
        assert!(!defaults.websocket_events);
        assert!(enabled.websocket_events);
    }

    #[test]
    fn canary_is_preferred_but_existing_session_and_fallback_are_preserved() {
        let (routing, config) = fixture();
        let canary = crate::config::Canary {
            percent: 100,
            teams: Default::default(),
            keys: Default::default(),
        };
        routing
            .state
            .lock()
            .unwrap()
            .canaries
            .get_mut("chat")
            .unwrap()[1] = Some(canary);
        let mut admission = Admission::default();
        admission.identity.key = "caller:team".into();
        let key = SessionKey::new("team", "chat", "session");
        let mut route = plain(&config);
        route.session = Some(key);
        let candidate = routing
            .next(&route, &HashSet::new(), &mut admission)
            .candidate
            .unwrap();
        assert_eq!(candidate.upstream, "second");
        routing
            .state
            .lock()
            .unwrap()
            .canaries
            .get_mut("chat")
            .unwrap()[1] = None;
        assert_eq!(
            routing
                .next(&route, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "second"
        );
        let route = plain(&config);
        let tried = [("second".to_owned(), "c".to_owned())]
            .into_iter()
            .collect();
        routing
            .state
            .lock()
            .unwrap()
            .canaries
            .get_mut("chat")
            .unwrap()[1] = Some(crate::config::Canary {
            percent: 100,
            teams: Default::default(),
            keys: Default::default(),
        });
        assert_eq!(
            routing
                .next(&route, &tried, &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "first"
        );
    }

    #[test]
    fn canary_requires_matching_audience_and_respects_zero_percent() {
        let (routing, config) = fixture();
        let mut rule = crate::config::Canary {
            percent: 100,
            teams: ["alpha".to_owned()].into_iter().collect(),
            keys: ["caller:other".to_owned()].into_iter().collect(),
        };
        routing
            .state
            .lock()
            .unwrap()
            .canaries
            .get_mut("chat")
            .unwrap()[1] = Some(rule.clone());
        let mut admission = Admission::default();
        admission.identity.key = "caller:team".into();
        let route = plain(&config);
        assert_eq!(
            routing
                .next(&route, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "first"
        );
        admission.identity.team = Some("alpha".into());
        assert_eq!(
            routing
                .next(&route, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "second"
        );
        admission.identity.team = None;
        admission.identity.key = "caller:other".into();
        assert_eq!(
            routing
                .next(&route, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "second"
        );
        rule.percent = 0;
        routing
            .state
            .lock()
            .unwrap()
            .canaries
            .get_mut("chat")
            .unwrap()[1] = Some(rule);
        assert_eq!(
            routing
                .next(&route, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "first"
        );
    }

    #[test]
    fn existing_stable_session_ignores_new_canary_and_nodes_share_bucket() {
        let (first, config) = fixture();
        let (second, _) = fixture();
        let rule = crate::config::Canary {
            percent: 37,
            teams: Default::default(),
            keys: Default::default(),
        };
        let mut admission = Admission::default();
        admission.identity.key = "caller:team".into();
        let mut bound = plain(&config);
        bound.session = Some(SessionKey::new("team", "chat", "stable"));
        assert_eq!(
            first
                .next(&bound, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "first"
        );
        for node in [&first, &second] {
            node.state.lock().unwrap().canaries.get_mut("chat").unwrap()[1] = Some(rule.clone());
        }
        assert_eq!(
            first
                .next(&bound, &HashSet::new(), &mut admission)
                .candidate
                .unwrap()
                .upstream,
            "first"
        );
        for i in 0..100 {
            let mut route = plain(&config);
            route.session = Some(SessionKey::new("team", "chat", &format!("session-{i}")));
            let mut a = Admission::default();
            let mut b = Admission::default();
            a.identity.key = "caller:team".into();
            b.identity.key = "caller:team".into();
            assert_eq!(
                first
                    .next(&route, &HashSet::new(), &mut a)
                    .candidate
                    .unwrap()
                    .upstream,
                second
                    .next(&route, &HashSet::new(), &mut b)
                    .candidate
                    .unwrap()
                    .upstream
            );
        }
    }

    #[test]
    fn failed_decision_carries_locked_revision() {
        let (routing, config) = fixture();
        routing.set_initial_revision("active-revision".into());
        let tried = [
            ("first".to_owned(), "a".to_owned()),
            ("first".to_owned(), "b".to_owned()),
            ("second".to_owned(), "c".to_owned()),
        ]
        .into_iter()
        .collect();
        let decision = routing.next(&plain(&config), &tried, &mut Admission::default());
        assert!(decision.candidate.is_err());
        assert_eq!(decision.revision, "active-revision");
    }

    #[test]
    fn canary_status_revision_and_rules_are_one_snapshot() {
        let (routing, _) = fixture();
        {
            let mut state = routing.state.lock().unwrap();
            state.revision = "old".into();
        }
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for i in 0..1000 {
                    let mut state = routing.state.lock().unwrap();
                    let enabled = i % 2 == 0;
                    state.revision = if enabled { "new" } else { "old" }.into();
                    state.canaries.get_mut("chat").unwrap()[1] =
                        enabled.then(|| crate::config::Canary {
                            percent: 100,
                            teams: Default::default(),
                            keys: Default::default(),
                        });
                }
            });
            for _ in 0..1000 {
                let (revision, canaries) = routing.canary_status();
                assert_eq!(revision == "new", canaries["chat"][1].is_some());
            }
        });
    }

    #[test]
    fn response_owner_pins_account_and_never_fails_over() {
        let (routing, mut config) = fixture();
        config.routing_strategies.insert(
            "chat".into(),
            crate::routing_policy::Strategy::LeastInflight,
        );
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
    fn pending_session_cannot_overwrite_another_catalog_with_same_target_and_account() {
        let (routing, config) = fixture();
        let config = Arc::new(config);
        let old = Arc::new(crate::gateway::CatalogSnapshot {
            config: Arc::clone(&config),
            revision: "old".into(),
        });
        let new = Arc::new(crate::gateway::CatalogSnapshot {
            config: Arc::clone(&config),
            revision: "new".into(),
        });
        let key = SessionKey::new("team", "chat", "same");
        let mut candidate = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        candidate.pending_session = Some(PendingSessionBinding {
            key: key.clone(),
            target: 0,
            previous: None,
            catalog: Some(old),
        });
        routing.state.lock().unwrap().sessions.bind_catalog(
            &key,
            0,
            &candidate.account,
            Instant::now(),
            Some(new),
        );
        assert!(matches!(
            routing.confirm_session(&candidate),
            Err(NoRoute::ContextConflict)
        ));
    }

    #[test]
    fn session_capacity_rejection_does_not_allocate_ip() {
        let (routing, mut config) = fixture();
        config.traffic = toml::from_str("[ip]\nmax_concurrent = 1\n").unwrap();
        {
            let mut state = routing.state.lock().unwrap();
            state.traffic = Traffic::new(&config.traffic);
            for i in 0..4096 {
                state.sessions.bind(
                    &SessionKey::new("team", "chat", &i.to_string()),
                    0,
                    "a",
                    Instant::now(),
                );
            }
        }
        let mut route = plain(&config);
        route.session = Some(SessionKey::new("team", "chat", "overflow"));
        let mut admission = Admission::default();
        admission.identity.ip = Some("192.0.2.1".parse().unwrap());
        assert!(matches!(
            routing
                .next(&route, &HashSet::new(), &mut admission)
                .candidate,
            Err(NoRoute::SessionCapacity)
        ));
        assert_eq!(routing.state.lock().unwrap().traffic.ip_counts(), (0, 0));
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
    fn least_inflight_selects_idle_account_within_target() {
        let (routing, mut config) = fixture();
        config.routing_strategies.insert(
            "chat".into(),
            crate::routing_policy::Strategy::LeastInflight,
        );
        let request = plain(&config);
        let first = routing
            .next(&request, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        let second = routing
            .next(&request, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(first.upstream, second.upstream);
        assert_ne!(first.account, second.account);
        drop(first);
        let third = routing
            .next(&request, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_ne!(second.account, third.account);
    }

    #[test]
    fn least_inflight_preserves_weighted_distribution_when_idle() {
        let (routing, mut config) = fixture();
        config.routing_strategies.insert(
            "chat".into(),
            crate::routing_policy::Strategy::LeastInflight,
        );
        let targets = config.models.get_mut("chat").unwrap();
        targets[0].priority = Some(0);
        targets[1].priority = Some(0);
        targets[0].weight = std::num::NonZeroU16::new(3).unwrap();
        let request = plain(&config);
        let mut counts = [0, 0];
        for _ in 0..8 {
            let candidate = routing
                .next(&request, &HashSet::new(), &mut Admission::default())
                .candidate
                .unwrap();
            counts[usize::from(candidate.upstream == "second")] += 1;
            drop(candidate);
        }
        assert_eq!(counts, [6, 2]);
    }

    #[test]
    fn latency_explores_each_alias_independently() {
        let (routing, mut config) = fixture();
        let (_, mut other_config) = fixture();
        config
            .models
            .insert("other".into(), other_config.models.remove("chat").unwrap());
        for alias in ["chat", "other"] {
            config
                .routing_strategies
                .insert(alias.into(), crate::routing_policy::Strategy::Latency);
        }
        {
            let mut state = routing.state.lock().unwrap();
            state
                .canaries
                .insert("other".into(), vec![None; config.models["other"].len()]);
            let epoch = state.upstreams["first"].accounts[0].epoch;
            let mut guard = state
                .scheduler
                .reserve(
                    "first",
                    "a",
                    epoch,
                    "m1",
                    crate::capabilities::Protocol::ChatCompletions,
                    true,
                )
                .unwrap();
            guard.dispatch();
            guard.first_content();
            let epoch_b = state.upstreams["first"].accounts[1].epoch;
            let mut b = state
                .scheduler
                .reserve(
                    "first",
                    "b",
                    epoch_b,
                    "m1",
                    crate::capabilities::Protocol::ChatCompletions,
                    true,
                )
                .unwrap();
            b.seed_sample(2_000.0, Duration::ZERO);
        }
        for round in 1..=16 {
            for alias in ["chat", "other"] {
                routing
                    .state
                    .lock()
                    .unwrap()
                    .upstreams
                    .get_mut("first")
                    .unwrap()
                    .next = 1;
                let mut route = plain(&config);
                route.alias = alias;
                route.requirements = Requirements::chat(&serde_json::json!({"messages":[]}), true);
                let selected = routing
                    .next(&route, &HashSet::new(), &mut Admission::default())
                    .candidate
                    .unwrap();
                assert_eq!(selected.account, if round == 16 { "b" } else { "a" });
            }
        }
    }

    #[test]
    fn exploration_capacity_falls_back_to_weighted_account_rotation() {
        let (routing, mut config) = fixture();
        config
            .routing_strategies
            .insert("chat".into(), crate::routing_policy::Strategy::Latency);
        {
            let mut state = routing.state.lock().unwrap();
            let epoch = state.upstreams["first"].accounts[0].epoch;
            let mut guard = state
                .scheduler
                .reserve(
                    "first",
                    "a",
                    epoch,
                    "m1",
                    crate::capabilities::Protocol::ChatCompletions,
                    true,
                )
                .unwrap();
            guard.dispatch();
            guard.first_content();
            drop(guard);
            state.upstreams.get_mut("first").unwrap().next = 1;
            for index in 0..16_384 {
                state.exploration.insert(format!("old\0{index}"), 0);
            }
        }
        let mut route = plain(&config);
        route.requirements = Requirements::chat(&serde_json::json!({"messages":[]}), true);
        let selected = routing
            .next(&route, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(selected.account, "b");
        assert_eq!(routing.state.lock().unwrap().exploration.len(), 16_384);
        routing.sweep_catalogs(Some(&HashSet::new()));
        assert!(routing.state.lock().unwrap().exploration.is_empty());
    }

    #[test]
    fn latency_missing_or_expired_account_sample_falls_back_to_load() {
        let (routing, mut config) = fixture();
        config
            .routing_strategies
            .insert("chat".into(), crate::routing_policy::Strategy::Latency);
        {
            let mut state = routing.state.lock().unwrap();
            let epoch = state.upstreams["first"].accounts[0].epoch;
            let mut a = state
                .scheduler
                .reserve(
                    "first",
                    "a",
                    epoch,
                    "m1",
                    crate::capabilities::Protocol::ChatCompletions,
                    true,
                )
                .unwrap();
            a.seed_sample(2_000.0, Duration::ZERO);
        }
        let mut route = plain(&config);
        route.requirements = Requirements::chat(&serde_json::json!({"messages":[]}), true);
        let first = routing
            .next(&route, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(first.account, "a");
        drop(first);
        {
            let mut state = routing.state.lock().unwrap();
            state.upstreams.get_mut("first").unwrap().next = 0;
            let epoch = state.upstreams["first"].accounts[1].epoch;
            let mut b = state
                .scheduler
                .reserve(
                    "first",
                    "b",
                    epoch,
                    "m1",
                    crate::capabilities::Protocol::ChatCompletions,
                    true,
                )
                .unwrap();
            b.seed_sample(10.0, Duration::from_secs(301));
        }
        let second = routing
            .next(&route, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(second.account, "a");
    }

    #[test]
    fn cold_upstream_timeout_defers_penalized_account() {
        let (routing, mut config) = fixture();
        config
            .routing_strategies
            .insert("chat".into(), crate::routing_policy::Strategy::Latency);
        {
            let mut state = routing.state.lock().unwrap();
            let epoch = state.upstreams["first"].accounts[0].epoch;
            let mut failed = state
                .scheduler
                .reserve(
                    "first",
                    "a",
                    epoch,
                    "m1",
                    crate::capabilities::Protocol::ChatCompletions,
                    true,
                )
                .unwrap();
            failed.dispatch();
            failed.failure();
            state.upstreams.get_mut("first").unwrap().next = 0;
        }
        let mut route = plain(&config);
        route.requirements = Requirements::chat(&serde_json::json!({"messages":[]}), true);
        let selected = routing
            .next(&route, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(selected.account, "b");
        drop(selected);
        config.routing_strategies.insert(
            "chat".into(),
            crate::routing_policy::Strategy::LeastInflight,
        );
        routing
            .state
            .lock()
            .unwrap()
            .upstreams
            .get_mut("first")
            .unwrap()
            .next = 0;
        let selected = routing
            .next(&plain(&config), &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(selected.account, "a");
    }

    #[test]
    fn latency_missing_target_sample_falls_back_to_weighted_idle_choice() {
        let (routing, mut config) = fixture();
        config
            .routing_strategies
            .insert("chat".into(), crate::routing_policy::Strategy::Latency);
        for target in config.models.get_mut("chat").unwrap() {
            target.priority = Some(0);
        }
        {
            let mut state = routing.state.lock().unwrap();
            for index in 0..2 {
                let account = &state.upstreams["first"].accounts[index];
                let (name, epoch) = (account.name.clone(), account.epoch);
                let mut guard = state
                    .scheduler
                    .reserve(
                        "first",
                        &name,
                        epoch,
                        "m1",
                        crate::capabilities::Protocol::ChatCompletions,
                        true,
                    )
                    .unwrap();
                guard.seed_sample(2_000.0, Duration::ZERO);
            }
        }
        let mut route = plain(&config);
        route.requirements = Requirements::chat(&serde_json::json!({"messages":[]}), true);
        let selected = routing
            .next(&route, &HashSet::new(), &mut Admission::default())
            .candidate
            .unwrap();
        assert_eq!(selected.upstream, "first");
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
