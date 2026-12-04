use crate::{
    audit::Audit,
    capabilities::{Profile, Requirements},
    distributed_traffic::DistributedTraffic,
    prompt_cache::PromptCacheKey,
    protocol::Operation,
    realtime_transport::{MAX_FRAME_BYTES, Upstream},
    response_context::ResourceLease,
    response_store::{ResponseStore, StoredResponse},
    routing::Candidate,
};
use axum::extract::ws::{Message as ClientMessage, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::Message;

const MAX_IDS: usize = 1024;
const TIMEOUT: Duration = Duration::from_secs(5);
const IDLE: Duration = Duration::from_secs(120);
const TOTAL: Duration = Duration::from_secs(30 * 60);

pub struct Scope {
    pub profile: Profile,
    pub policy: Option<crate::chat_request_policy::Policy>,
    pub alias: String,
    pub candidate: Candidate,
    pub base_url: String,
    pub store: Option<ResponseStore>,
    pub previous: Option<StoredResponse>,
    pub(crate) lease: Option<ResourceLease>,
    pub(crate) shared_resources: Option<Arc<DistributedTraffic>>,
}

struct Entry {
    binding: StoredResponse,
    lane: String,
    persist: bool,
    done: bool,
}
struct Pending {
    persist: bool,
    parent: Option<String>,
}
struct State {
    by_raw: HashMap<String, Entry>,
    by_public: HashMap<String, String>,
    pending: HashMap<String, Pending>,
    calls: HashSet<String>,
}

impl State {
    fn new() -> Self {
        Self {
            by_raw: HashMap::new(),
            by_public: HashMap::new(),
            pending: HashMap::new(),
            calls: HashSet::new(),
        }
    }
    fn add(&mut self, entry: Entry) -> Result<(), ()> {
        if self.by_raw.len() >= MAX_IDS
            || self.by_raw.contains_key(&entry.binding.upstream_id)
            || self.by_public.contains_key(&entry.binding.public_id)
        {
            return Err(());
        }
        self.by_public.insert(
            entry.binding.public_id.clone(),
            entry.binding.upstream_id.clone(),
        );
        self.by_raw.insert(entry.binding.upstream_id.clone(), entry);
        Ok(())
    }
}

fn lane(value: &Value) -> Result<String, ()> {
    match value.get("stream_id") {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s))
            if !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control) =>
        {
            Ok(s.clone())
        }
        _ => Err(()),
    }
}
fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 512 && !id.chars().any(char::is_control)
}
fn raw_parent(
    value: &mut Value,
    state: &State,
    expected_lane: Option<&str>,
) -> Result<Option<String>, ()> {
    let Some(parent) = value.get("previous_response_id").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let raw = state
        .by_public
        .get(parent.as_str().ok_or(())?)
        .ok_or(())?
        .clone();
    let entry = state.by_raw.get(&raw).ok_or(())?;
    if expected_lane.is_some_and(|lane| entry.lane != lane) {
        return Err(());
    }
    value["previous_response_id"] = Value::String(raw.clone());
    Ok(Some(raw))
}
fn allowed_request(value: &Value, profile: &Profile) -> bool {
    if Operation::Responses.external_context(value) {
        return false;
    }
    let requirements =
        if value.get("input").is_none() && value.get("generate") == Some(&Value::Bool(false)) {
            let mut warmup = value.clone();
            warmup["input"] = json!([]);
            Requirements::responses_websocket(&warmup)
        } else {
            Requirements::responses_websocket(value)
        };
    requirements.mismatch(profile).is_none()
}

pub fn valid_first(value: &Value) -> bool {
    value.get("type").and_then(Value::as_str) == Some("response.create")
        && lane(value).is_ok()
        && value.get("stream").is_none()
        && !Operation::Responses.external_context(value)
        && value
            .get("input")
            .is_none_or(|input| valid_input_refs(input, &HashSet::new()))
}

fn valid_input_refs(value: &Value, calls: &HashSet<String>) -> bool {
    match value {
        Value::Object(map) => {
            let kind = map.get("type").and_then(Value::as_str);
            if matches!(kind, Some("reasoning" | "item_reference"))
                || map.contains_key("previous_response_id")
                || map.contains_key("response_id")
            {
                return false;
            }
            if matches!(kind, Some("function_call" | "function_call_output"))
                && !map
                    .get("call_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| calls.contains(id))
            {
                return false;
            }
            if map.contains_key("id")
                && matches!(
                    kind,
                    Some("message" | "function_call" | "function_call_output" | "reasoning")
                )
            {
                return false;
            }
            map.values().all(|value| valid_input_refs(value, calls))
        }
        Value::Array(items) => items.iter().all(|value| valid_input_refs(value, calls)),
        _ => true,
    }
}
fn record_calls(value: &Value, calls: &mut HashSet<String>) -> Result<(), ()> {
    match value {
        Value::Object(map) => {
            if map.get("type").and_then(Value::as_str) == Some("function_call")
                && let Some(id) = map.get("call_id").and_then(Value::as_str)
            {
                if !valid_id(id) || (calls.len() >= MAX_IDS && !calls.contains(id)) {
                    return Err(());
                }
                calls.insert(id.to_owned());
            }
            for value in map.values() {
                record_calls(value, calls)?;
            }
        }
        Value::Array(items) => {
            for value in items {
                record_calls(value, calls)?;
            }
        }
        _ => {}
    }
    Ok(())
}
fn prepare(value: &mut Value, state: &mut State, scope: &Scope, caller: &str) -> Result<(), ()> {
    if !value.is_object() || value.to_string().len() > MAX_FRAME_BYTES {
        return Err(());
    }
    let kind = value.get("type").and_then(Value::as_str).ok_or(())?;
    match kind {
        "response.create" => {
            if value.get("stream").is_some()
                || value
                    .get("background")
                    .is_some_and(|v| v != false && !v.is_null())
            {
                return Err(());
            }
            let lane = lane(value)?;
            if state.pending.len() >= MAX_IDS
                || state.pending.contains_key(&lane)
                || value.get("model").and_then(Value::as_str) != Some(&scope.alias)
                || !allowed_request(value, &scope.profile)
                || value
                    .get("input")
                    .is_some_and(|input| !valid_input_refs(input, &state.calls))
            {
                return Err(());
            }
            let persist = match value.get("store") {
                None | Some(Value::Null) => true,
                Some(Value::Bool(v)) => *v,
                _ => return Err(()),
            };
            if persist && scope.store.is_none() {
                return Err(());
            }
            let parent = raw_parent(value, state, None)?;
            let cache = PromptCacheKey::take(Operation::Responses, value)?;
            if let Some(cache) = cache {
                cache.apply(
                    value,
                    Operation::Responses,
                    caller,
                    &scope.alias,
                    &scope.candidate,
                );
            }
            value["model"] = json!(scope.candidate.model);
            state.pending.insert(lane, Pending { persist, parent });
        }
        "response.steer" => {
            if value.as_object().is_none_or(|v| {
                v.keys().any(|k| {
                    !matches!(
                        k.as_str(),
                        "type" | "previous_response_id" | "input" | "stream_id"
                    )
                })
            }) {
                return Err(());
            }
            let expected = value.get("stream_id").map(|_| lane(value)).transpose()?;
            let parent = raw_parent(value, state, expected.as_deref())?.ok_or(())?;
            if state.by_raw.get(&parent).is_none_or(|e| e.done)
                || !allowed_request(value, &scope.profile)
                || value
                    .get("input")
                    .is_some_and(|input| !valid_input_refs(input, &state.calls))
            {
                return Err(());
            }
        }
        _ => return Err(()),
    }
    Ok(())
}

fn rewrite_refs(value: &mut Value, state: &State) -> Result<(), ()> {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(key.as_str(), "response_id" | "previous_response_id")
                    && !value.is_null()
                {
                    let raw = value.as_str().ok_or(())?;
                    let entry = state.by_raw.get(raw).ok_or(())?;
                    *value = json!(entry.binding.public_id);
                } else {
                    rewrite_refs(value, state)?;
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                rewrite_refs(item, state)?;
            }
        }
        _ => {}
    }
    Ok(())
}

struct Usage {
    prompt: u64,
    output: u64,
    total: u64,
    cached: u64,
    valid: bool,
    cache_valid: bool,
    count: usize,
}
impl Usage {
    fn new() -> Self {
        Self {
            prompt: 0,
            output: 0,
            total: 0,
            cached: 0,
            valid: true,
            cache_valid: true,
            count: 0,
        }
    }
    fn add(&mut self, value: &Value) {
        self.count += 1;
        if let Some(v) = Operation::Responses.usage(value) {
            let totals = v
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .zip(v.get("completion_tokens").and_then(Value::as_u64))
                .zip(v.get("total_tokens").and_then(Value::as_u64));
            if let Some(((p, o), t)) = totals.and_then(|((p, o), t)| {
                self.prompt
                    .checked_add(p)
                    .zip(self.output.checked_add(o))
                    .zip(self.total.checked_add(t))
            }) {
                self.prompt = p;
                self.output = o;
                self.total = t;
            } else {
                self.valid = false;
            }
            if let Some(cached) = v
                .get("cached_input_tokens")
                .and_then(Value::as_u64)
                .and_then(|n| self.cached.checked_add(n))
            {
                self.cached = cached;
            } else {
                self.cache_valid = false;
            }
        } else {
            self.valid = false;
        }
    }
    fn apply(&self, audit: &mut Audit, state: &State) {
        if self.count > 0
            && self.valid
            && state.pending.is_empty()
            && state
                .by_raw
                .values()
                .all(|v| v.done || v.binding.public_id.is_empty())
        {
            let mut value = json!({"prompt_tokens":self.prompt,"completion_tokens":self.output,"total_tokens":self.total});
            if self.cache_valid {
                value["cached_input_tokens"] = json!(self.cached);
            }
            audit.usage(&value);
        }
    }
}

async fn server_event(
    value: &mut Value,
    state: &mut State,
    scope: &Scope,
    caller: &str,
    usage: &mut Usage,
) -> Result<(), ()> {
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or(())?
        .to_owned();
    if kind == "response.created" {
        let lane = lane(value)?;
        let raw = value
            .pointer("/response/id")
            .and_then(Value::as_str)
            .filter(|id| valid_id(id))
            .ok_or(())?
            .to_owned();
        let previous = value
            .pointer("/response/previous_response_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let pending = state.pending.remove(&lane);
        let persist = if let Some(pending) = pending {
            if previous != pending.parent && previous.is_some() {
                return Err(());
            }
            pending.persist
        } else {
            let previous = previous
                .as_ref()
                .and_then(|id| state.by_raw.get(id))
                .filter(|e| e.lane == lane)
                .ok_or(())?;
            previous.persist
        };
        let binding = StoredResponse {
            public_id: format!("resp_sluice_{}", uuid::Uuid::new_v4().simple()),
            upstream_id: raw.clone(),
            caller: caller.into(),
            alias: scope.alias.clone(),
            upstream: scope.candidate.upstream.clone(),
            account: scope.candidate.account.clone(),
            model: scope.candidate.model.clone(),
            base_url: scope.base_url.clone(),
        };
        if state.by_raw.len() >= MAX_IDS || state.by_raw.contains_key(&raw) {
            return Err(());
        }
        if persist {
            let store = scope.store.as_ref().ok_or(())?;
            timeout(TIMEOUT, store.insert(binding.clone()))
                .await
                .map_err(|_| ())?
                .map_err(|_| ())?;
        }
        state.add(Entry {
            binding,
            lane,
            persist,
            done: false,
        })?;
    }
    if matches!(
        kind.as_str(),
        "response.completed" | "response.incomplete" | "response.failed"
    ) {
        let raw = value
            .pointer("/response/id")
            .and_then(Value::as_str)
            .ok_or(())?;
        let entry = state.by_raw.get_mut(raw).ok_or(())?;
        if entry.done {
            return Err(());
        }
        entry.done = true;
        usage.add(value);
    }
    record_calls(value, &mut state.calls)?;
    if kind == "error" {
        if let Ok(lane) = lane(value) {
            state.pending.remove(&lane);
        }
        usage.valid = false;
    }
    if let Some(error) = value.get_mut("error") {
        *error = json!({"type":"server_error","code":"upstream_responses_websocket_error","message":"upstream Responses WebSocket error"});
    }
    if let Some(error) = value.pointer_mut("/response/error")
        && !error.is_null()
    {
        *error = json!({"code":"upstream_response_failed","message":"upstream response failed"});
    }
    if let Some(response) = value.get_mut("response").filter(|v| v.is_object()) {
        if let Some(raw) = response.get("id").and_then(Value::as_str) {
            response["id"] = json!(state.by_raw.get(raw).ok_or(())?.binding.public_id);
        }
        if response.get("model").is_some() {
            response["model"] = json!(scope.alias);
        }
    }
    rewrite_refs(value, state)
}

#[derive(Default)]
struct ActiveLeases {
    resources: HashMap<String, ResourceLease>,
    lanes: HashMap<String, HashSet<String>>,
}

impl ActiveLeases {
    fn live(&self) -> bool {
        self.resources.values().all(ResourceLease::live)
    }

    fn register(&mut self, lane: String, id: String) {
        self.lanes.entry(lane).or_default().insert(id);
    }

    fn release_lane(&mut self, lane: &str) {
        let Some(released) = self.lanes.remove(lane) else {
            return;
        };
        for id in released {
            if !self.lanes.values().any(|refs| refs.contains(&id)) {
                self.resources.remove(&id);
            }
        }
    }
}

async fn protect_parent(
    scope: &Scope,
    state: &State,
    first_or_next: &Value,
    leases: &mut ActiveLeases,
    deadline: Instant,
) -> Result<(), ()> {
    let Some(distributed) = &scope.shared_resources else {
        return Ok(());
    };
    let Some(entry) = first_or_next
        .get("previous_response_id")
        .and_then(Value::as_str)
        .and_then(|id| state.by_public.get(id))
        .and_then(|raw| state.by_raw.get(raw))
        .filter(|entry| entry.persist)
    else {
        return Ok(());
    };
    let binding = &entry.binding;
    let lane = if first_or_next.get("type").and_then(Value::as_str) == Some("response.steer") {
        entry.lane.clone()
    } else {
        lane(first_or_next)?
    };
    if let Some(lease) = leases.resources.get(&binding.public_id) {
        if !matches!(timeout_at(deadline, lease.confirm()).await, Ok(true)) {
            return Err(());
        }
        leases.register(lane, binding.public_id.clone());
        return Ok(());
    }
    let lease = timeout_at(
        deadline,
        distributed.lock_resource(&binding.caller, &binding.public_id),
    )
    .await
    .map_err(|_| ())?
    .map_err(|_| ())?;
    let store = scope.store.as_ref().ok_or(())?;
    let found = timeout_at(deadline, store.lookup(&binding.caller, &binding.public_id))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())?;
    if found.as_ref() != Some(binding) {
        return Err(());
    }
    leases
        .resources
        .insert(binding.public_id.clone(), ResourceLease::Shared(lease));
    leases.register(lane, binding.public_id.clone());
    Ok(())
}

pub async fn relay(
    mut client: WebSocket,
    mut upstream: Upstream,
    mut audit: Audit,
    mut scope: Scope,
    mut first: Value,
    gateway: &crate::gateway::Gateway,
    dispatch: crate::auth::DispatchAuth<'_>,
) {
    let mut state = State::new();
    let mut leases = ActiveLeases::default();
    let event_mode = gateway.config.traffic.websocket_events;
    let mut event_pending = HashMap::<String, crate::gateway::EventAdmission>::new();
    let mut event_active = HashMap::<String, crate::gateway::EventAdmission>::new();
    if let Some(previous) = scope.previous.clone() {
        if let Some(lease) = scope.lease.take() {
            leases.resources.insert(previous.public_id.clone(), lease);
        }
        let ok = previous.caller == audit.caller
            && previous.alias == scope.alias
            && previous.upstream == scope.candidate.upstream
            && previous.account == scope.candidate.account
            && previous.model == scope.candidate.model
            && previous.base_url == scope.base_url;
        let initial_lane = lane(&first).unwrap_or_default();
        if !ok
            || state
                .add(Entry {
                    binding: previous,
                    lane: initial_lane,
                    persist: true,
                    done: true,
                })
                .is_err()
        {
            audit.finish(400, "responses_ws_invalid_context");
            return;
        }
    }
    if protect_parent(
        &scope,
        &state,
        &first,
        &mut leases,
        Instant::now() + TIMEOUT,
    )
    .await
    .is_err()
    {
        audit.finish(503, "resource_lease_unavailable");
        return;
    }
    if prepare(&mut first, &mut state, &scope, &audit.caller).is_err() {
        audit.finish(400, "responses_ws_invalid_event");
        return;
    }
    if !dispatch.allows(&audit.caller).await {
        audit.finish(401, "invalid_api_key");
        return;
    }
    if !gateway.model_allowed(&audit.caller, &scope.alias) {
        audit.finish(404, "model_not_found");
        return;
    }
    if event_mode {
        match crate::gateway::admit_websocket_event(gateway, &audit, &scope.candidate).await {
            Ok(permit) => {
                event_pending.insert(lane(&first).unwrap_or_default(), permit);
            }
            Err(rejection) => {
                let message = rejection.frame(&audit, &scope.candidate);
                let _ = timeout(TIMEOUT, client.send(ClientMessage::Text(message.into()))).await;
                audit.finish(rejection.status, rejection.code);
                return;
            }
        }
    }
    if !gateway.model_allowed(&audit.caller, &scope.alias) {
        event_pending.clear();
        audit.finish(404, "model_not_found");
        return;
    }
    if !matches!(
        timeout(
            TIMEOUT,
            upstream.send(Message::Text(first.to_string().into()))
        )
        .await,
        Ok(Ok(()))
    ) {
        audit.finish(502, "responses_ws_upstream_error");
        return;
    }
    let mut usage = Usage::new();
    let deadline = Instant::now() + TOTAL;
    let mut activity = Instant::now() + IDLE;
    let mut outcome = (200, "responses_ws_closed");
    let mut lease_watch = tokio::time::interval(Duration::from_secs(1));
    lease_watch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = lease_watch.tick(), if !leases.resources.is_empty() => {
                if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
            }
            _ = tokio::time::sleep_until(deadline.min(activity)) => { outcome=(200,"responses_ws_timeout"); break; }
            incoming=client.next() => {
                let Some(Ok(message))=incoming else { break; };
                activity=Instant::now()+IDLE;
                let output=match message {
                    ClientMessage::Text(text) => {
                        if !dispatch.allows(&audit.caller).await { outcome=(401,"invalid_api_key"); break; }
                        if !gateway.model_allowed(&audit.caller, &scope.alias) { outcome=(404,"model_not_found"); break; }
                        if text.len()>MAX_FRAME_BYTES { outcome=(400,"responses_ws_invalid_event"); break; }
                        let Ok(mut value)=serde_json::from_str::<Value>(&text) else { outcome=(400,"responses_ws_invalid_event"); break; };
                        if let Some(policy) = &scope.policy
                            && let Err((status, reason)) = policy.apply_frame(
                                crate::capabilities::Protocol::ResponsesWebSocket, &mut value, &audit)
                        {
                            outcome = (status, reason);
                            let message = crate::chat_request_policy::frame_error(status, reason, &audit.id);
                            let _ = timeout(TIMEOUT, client.send(ClientMessage::Text(message.into()))).await;
                            break;
                        }
                        if event_mode && value.get("type").and_then(Value::as_str) == Some("response.steer") { outcome=(400,"responses_ws_steer_unsupported"); break; }
                        let create_lane = if event_mode && value.get("type").and_then(Value::as_str) == Some("response.create") { lane(&value).ok() } else { None };
                        if let Some(ref lane) = create_lane
                            && state.pending.contains_key(lane)
                        {
                            let error = crate::gateway::EventRejection::busy("responses_ws_lane_pending").frame(&audit, &scope.candidate);
                            if !matches!(timeout(TIMEOUT, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        let parent_request = value.clone();
                        if prepare(&mut value,&mut state,&scope,&audit.caller).is_err() { outcome=(400,"responses_ws_invalid_event"); break; }
                        if let Some(ref lane) = create_lane {
                            match crate::gateway::admit_websocket_event(gateway, &audit, &scope.candidate).await {
                                Ok(permit) => { event_pending.insert(lane.clone(), permit); }
                                Err(rejection) => {
                                    state.pending.remove(lane);
                                    let error = rejection.frame(&audit, &scope.candidate);
                                    if !matches!(timeout(TIMEOUT,client.send(ClientMessage::Text(error.into()))).await,Ok(Ok(()))) { break; }
                                    continue;
                                }
                            }
                        }
                        if protect_parent(&scope,&state,&parent_request,&mut leases,deadline.min(Instant::now()+TIMEOUT)).await.is_err() {
                            outcome=(503,"resource_lease_unavailable");break;
                        }
                        if parent_request.get("type").and_then(Value::as_str) == Some("response.create") && !gateway.model_allowed(&audit.caller, &scope.alias) {
                            if let Some(lane) = &create_lane { event_pending.remove(lane); }
                            outcome=(404,"model_not_found"); break;
                        }
                        Message::Text(value.to_string().into())
                    }
                    ClientMessage::Ping(v)=>Message::Ping(v), ClientMessage::Pong(v)=>Message::Pong(v), ClientMessage::Close(_)=>break,
                    ClientMessage::Binary(_)=>{outcome=(400,"responses_ws_invalid_event");break;}
                };
                if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                if !matches!(timeout_at(deadline.min(Instant::now()+TIMEOUT),upstream.send(output)).await,Ok(Ok(()))) { outcome=(502,"responses_ws_upstream_error"); break; }
            }
            incoming=upstream.next() => {
                if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                let mut released_lane = None;
                let output=match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if text.len()>MAX_FRAME_BYTES {outcome=(502,"responses_ws_upstream_error");break;}
                        let Ok(mut value)=serde_json::from_str::<Value>(&text) else {outcome=(502,"responses_ws_upstream_error");break;};
                        let kind = value.get("type").and_then(Value::as_str).unwrap_or("").to_owned();
                        let raw = value.pointer("/response/id").and_then(Value::as_str).map(str::to_owned);
                        let event_lane = lane(&value).ok();
                        let event_usage = Operation::Responses.usage(&value);
                        if event_mode && kind == "error" { outcome=(502,"responses_ws_upstream_error"); break; }
                        if event_mode && kind == "response.created" {
                            let valid = event_lane.as_ref().zip(raw.as_ref()).is_some_and(|(lane, raw)| {
                                valid_id(raw) && state.pending.contains_key(lane) && event_pending.contains_key(lane)
                                    && !state.by_raw.contains_key(raw) && !event_active.contains_key(raw)
                            });
                            if !valid { outcome=(502,"responses_ws_unexpected_response"); break; }
                        }
                        if event_mode && matches!(kind.as_str(),"response.completed" | "response.incomplete" | "response.failed") {
                            let valid = raw.as_ref().is_some_and(|raw| {
                                event_active.contains_key(raw) && state.by_raw.get(raw).is_some_and(|entry| {
                                    !entry.done && match value.get("stream_id") {
                                        None => true,
                                        Some(_) => event_lane.as_ref() == Some(&entry.lane),
                                    }
                                })
                            });
                            if !valid { outcome=(502,"responses_ws_unexpected_response"); break; }
                        }
                        if server_event(&mut value,&mut state,&scope,&audit.caller,&mut usage).await.is_err() {outcome=(502,"responses_ws_upstream_error");break;}
                        if event_mode && kind == "response.created" {
                            let Some(lane) = event_lane else {outcome=(502,"responses_ws_upstream_error");break;};
                            let Some(raw) = raw.clone() else {outcome=(502,"responses_ws_upstream_error");break;};
                            let Some(permit) = event_pending.remove(&lane) else {outcome=(502,"responses_ws_unexpected_response");break;};
                            if event_active.insert(raw,permit).is_some() {outcome=(502,"responses_ws_unexpected_response");break;}
                        }
                        if event_mode && matches!(kind.as_str(),"response.completed" | "response.incomplete" | "response.failed") {
                            let Some(raw) = raw else {outcome=(502,"responses_ws_upstream_error");break;};
                            let Some(mut permit) = event_active.remove(&raw) else {outcome=(502,"responses_ws_unexpected_response");break;};
                            if event_usage.as_ref().is_some_and(|v|v.get("total_tokens").and_then(Value::as_u64).is_some()) {
                                permit.settle(event_usage.as_ref().and_then(|v|v.get("prompt_tokens")).and_then(Value::as_u64), event_usage.as_ref().and_then(|v|v.get("completion_tokens")).and_then(Value::as_u64));
                            }
                        }
                        if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                        released_lane = match value.get("type").and_then(Value::as_str) {
                            Some("response.completed" | "response.incomplete" | "response.failed") => value
                                .pointer("/response/id").and_then(Value::as_str)
                                .and_then(|id| state.by_public.get(id))
                                .and_then(|raw| state.by_raw.get(raw))
                                .map(|entry| entry.lane.clone()),
                            Some("error") => lane(&value).ok(),
                            _ => None,
                        };
                        audit.first_byte(); activity=Instant::now()+IDLE;
                        ClientMessage::Text(value.to_string().into())
                    }
                    Some(Ok(Message::Ping(v)))=>ClientMessage::Ping(v), Some(Ok(Message::Pong(v)))=>ClientMessage::Pong(v),
                    Some(Ok(Message::Close(_)))=>break,
                    _=>{outcome=(502,"responses_ws_upstream_error");break;}
                };
                if !matches!(timeout_at(deadline.min(Instant::now()+TIMEOUT),client.send(output)).await,Ok(Ok(()))) {outcome=(499,"responses_ws_client_closed");break;}
                if let Some(lane) = released_lane
                    && !state.pending.contains_key(&lane)
                    && !state.by_raw.values().any(|entry| entry.lane == lane && !entry.done)
                {
                    leases.release_lane(&lane);
                }
            }
        }
    }
    usage.apply(&mut audit, &state);
    if audit.finish_durable(outcome.0, outcome.1).await.is_err() {
        let message = json!({"type":"error","error":{"type":"server_error","code":"usage_commit_unavailable","message":"usage persistence unavailable"}});
        let _ = timeout(
            Duration::from_millis(500),
            client.send(ClientMessage::Text(message.to_string().into())),
        )
        .await;
    }
    let close_timeout = Duration::from_millis(500);
    let _ = tokio::join!(
        timeout(close_timeout, upstream.close(None)),
        timeout(close_timeout, client.close())
    );
}
