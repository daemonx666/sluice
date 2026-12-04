use crate::{
    audit::Audit,
    capabilities::{Profile, Requirements},
    distributed_traffic::DistributedTraffic,
    prompt_cache::PromptCacheKey,
    protocol::Operation,
    realtime_transport::{IdKey, MAX_FRAME_BYTES, Upstream, deadline_wait, id_key},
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
const MAX_PENDING_STEERS: usize = 16;
const MAX_STEER_BYTES: usize = 4 * 1024 * 1024;
const MAX_STEER_PARTS: usize = 256;

fn steer_capacity(pending: usize, bytes: usize, incoming: usize) -> bool {
    pending < MAX_PENDING_STEERS
        && bytes
            .checked_add(incoming)
            .is_some_and(|total| total <= MAX_STEER_BYTES)
}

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
    required: HashSet<(String, String)>,
}
struct Pending {
    persist: bool,
    parent: Option<String>,
}
struct Steer {
    parent: String,
    id: Option<String>,
    accepted: bool,
    pending: bool,
    input: Value,
    bytes: usize,
    explicit_sent: bool,
    required: Option<HashSet<(String, String)>>,
}
struct State {
    by_raw: HashMap<String, Entry>,
    by_public: HashMap<String, String>,
    pending: HashMap<String, Pending>,
    calls: HashSet<IdKey>,
    approvals: HashSet<IdKey>,
}

impl State {
    fn new() -> Self {
        Self {
            by_raw: HashMap::new(),
            by_public: HashMap::new(),
            pending: HashMap::new(),
            calls: HashSet::new(),
            approvals: HashSet::new(),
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

fn valid_steer_input(input: &Value) -> bool {
    if input.is_string() {
        return true;
    }
    input.as_array().is_some_and(|items| {
        let count = items.iter().try_fold(0usize, |count, item| {
            let parts = item
                .get("content")
                .and_then(Value::as_array)
                .map_or(1, Vec::len);
            count.checked_add(1)?.checked_add(parts)
        });
        count.is_some_and(|count| count <= MAX_STEER_PARTS)
            && !items.is_empty()
            && items.iter().all(|item| {
                let Some(map) = item.as_object() else {
                    return false;
                };
                if map
                    .keys()
                    .any(|k| !matches!(k.as_str(), "type" | "role" | "content"))
                    || map.get("role").and_then(Value::as_str) != Some("user")
                    || map
                        .get("type")
                        .is_some_and(|v| v.as_str() != Some("message"))
                {
                    return false;
                }
                let Some(content) = map.get("content") else {
                    return false;
                };
                content.is_string()
                    || content.as_array().is_some_and(|parts| {
                        !parts.is_empty()
                            && parts.iter().all(|part| {
                                let Some(fields) = part.as_object() else {
                                    return false;
                                };
                                match part.get("type").and_then(Value::as_str) {
                                    Some("input_text") => {
                                        fields.keys().all(|k| matches!(k.as_str(), "type" | "text"))
                                            && part.get("text").is_some_and(Value::is_string)
                                    }
                                    Some("input_image") => {
                                        fields.keys().all(|k| {
                                            matches!(k.as_str(), "type" | "image_url" | "detail")
                                        }) && part.get("image_url").is_some_and(Value::is_string)
                                            && part.get("detail").is_none_or(Value::is_string)
                                    }
                                    Some("input_file") => {
                                        fields.keys().all(|k| {
                                            matches!(
                                                k.as_str(),
                                                "type" | "file_data" | "file_url" | "filename"
                                            )
                                        }) && part.get("filename").is_none_or(Value::is_string)
                                            && ["file_data", "file_url"]
                                                .iter()
                                                .filter(|key| {
                                                    part.get(**key).is_some_and(Value::is_string)
                                                })
                                                .count()
                                                == 1
                                    }
                                    _ => false,
                                }
                            })
                    })
            })
    })
}

fn required_inputs(items: &Value, stubs: bool) -> Result<HashSet<(String, String)>, ()> {
    let mut required = HashSet::new();
    for item in items.as_array().ok_or(())? {
        let kind = item.get("type").and_then(Value::as_str).ok_or(())?;
        let output = if stubs {
            kind
        } else {
            match kind {
                "function_call" => "function_call_output",
                "custom_tool_call" => "custom_tool_call_output",
                "computer_call" => "computer_call_output",
                "shell_call" => "shell_call_output",
                "apply_patch_call" => "apply_patch_call_output",
                "tool_search_call"
                    if item.get("execution").and_then(Value::as_str) == Some("client") =>
                {
                    "tool_search_output"
                }
                "mcp_approval_request" => "mcp_approval_response",
                _ => continue,
            }
        };
        let key = match output {
            "function_call_output"
            | "custom_tool_call_output"
            | "computer_call_output"
            | "shell_call_output"
            | "apply_patch_call_output"
            | "tool_search_output" => "call_id",
            "mcp_approval_response" => {
                if stubs {
                    "approval_request_id"
                } else {
                    "id"
                }
            }
            _ => return Err(()),
        };
        let id = item
            .get(key)
            .and_then(Value::as_str)
            .filter(|id| valid_id(id))
            .ok_or(())?;
        if required.len() >= MAX_STEER_PARTS || !required.insert((output.to_owned(), id.to_owned()))
        {
            return Err(());
        }
    }
    if stubs && required.is_empty() {
        return Err(());
    }
    Ok(required)
}

fn matches_required_input(input: Option<&Value>, required: &HashSet<(String, String)>) -> bool {
    if required.is_empty() {
        return false;
    }
    let Some(items) = input.and_then(Value::as_array) else {
        return false;
    };
    if items.len() > MAX_STEER_PARTS {
        return false;
    }
    let mut supplied = HashSet::new();
    for item in items {
        if item.get("role").and_then(Value::as_str) == Some("user") {
            if !valid_steer_input(&Value::Array(vec![item.clone()])) {
                return false;
            }
            continue;
        }
        let Some(kind) = item.get("type").and_then(Value::as_str) else {
            return false;
        };
        let id = if kind == "mcp_approval_response" {
            if !item.get("approve").is_some_and(Value::is_boolean) {
                return false;
            }
            item.get("approval_request_id").and_then(Value::as_str)
        } else {
            if item.get("output").is_none_or(Value::is_null) {
                return false;
            }
            item.get("call_id").and_then(Value::as_str)
        };
        let Some(id) = id else {
            return false;
        };
        let key = (kind.to_owned(), id.to_owned());
        if !required.contains(&key) || !supplied.insert(key) {
            return false;
        }
    }
    supplied == *required
}

pub fn valid_first(value: &Value) -> bool {
    value.get("type").and_then(Value::as_str) == Some("response.create")
        && lane(value).is_ok()
        && value.get("stream").is_none()
        && !Operation::Responses.external_context(value)
        && value
            .get("input")
            .is_none_or(|input| valid_input_refs(input, &HashSet::new(), &HashSet::new()))
}

fn valid_input_refs(value: &Value, calls: &HashSet<IdKey>, approvals: &HashSet<IdKey>) -> bool {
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
                    .is_some_and(|id| calls.contains(&id_key(id)))
            {
                return false;
            }
            if kind == Some("mcp_approval_response")
                && !map
                    .get("approval_request_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| approvals.contains(&id_key(id)))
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
            map.values()
                .all(|value| valid_input_refs(value, calls, approvals))
        }
        Value::Array(items) => items
            .iter()
            .all(|value| valid_input_refs(value, calls, approvals)),
        _ => true,
    }
}
fn record_calls(
    value: &Value,
    calls: &mut HashSet<IdKey>,
    approvals: &mut HashSet<IdKey>,
    strict: bool,
) -> Result<(), ()> {
    match value {
        Value::Object(map) => {
            if map.get("type").and_then(Value::as_str) == Some("function_call")
                && let Some(id) = map.get("call_id").and_then(Value::as_str)
            {
                let key = id_key(id);
                if !valid_id(id) || (calls.len() >= MAX_IDS && !calls.contains(&key)) {
                    return Err(());
                }
                calls.insert(key);
            }
            if map.get("type").and_then(Value::as_str) == Some("mcp_approval_request") {
                if let Some(id) = map.get("id").and_then(Value::as_str) {
                    let key = id_key(id);
                    if (strict && !valid_id(id))
                        || (approvals.len() >= MAX_IDS && !approvals.contains(&key))
                    {
                        return Err(());
                    }
                    approvals.insert(key);
                } else if strict {
                    return Err(());
                }
            }
            for value in map.values() {
                record_calls(value, calls, approvals, strict)?;
            }
        }
        Value::Array(items) => {
            for value in items {
                record_calls(value, calls, approvals, strict)?;
            }
        }
        _ => {}
    }
    Ok(())
}
fn prepare(
    value: &mut Value,
    state: &mut State,
    scope: &Scope,
    caller: &str,
    event_mode: bool,
) -> Result<(), ()> {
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
                    .is_some_and(|input| !valid_input_refs(input, &state.calls, &state.approvals))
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
                }) || (event_mode && v.contains_key("stream_id"))
            }) {
                return Err(());
            }
            let expected = value.get("stream_id").map(|_| lane(value)).transpose()?;
            let parent = raw_parent(value, state, expected.as_deref())?.ok_or(())?;
            if state.by_raw.get(&parent).is_none_or(|e| e.done)
                || (event_mode && value.get("input").is_none_or(|v| !valid_steer_input(v)))
                || !allowed_request(value, &scope.profile)
                || value
                    .get("input")
                    .is_some_and(|input| !valid_input_refs(input, &state.calls, &state.approvals))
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
    cache_write: u64,
    valid: bool,
    cache_valid: bool,
    write_valid: bool,
    known: usize,
}
impl Usage {
    fn new() -> Self {
        Self {
            prompt: 0,
            output: 0,
            total: 0,
            cached: 0,
            cache_write: 0,
            valid: true,
            cache_valid: true,
            write_valid: true,
            known: 0,
        }
    }
    fn add(&mut self, value: &Value) {
        if let Some(v) = value
            .pointer("/response/usage")
            .and_then(crate::audit::validated_websocket_usage)
        {
            let totals = self
                .prompt
                .checked_add(v.input)
                .filter(|n| *n <= i64::MAX as u64)
                .zip(
                    self.output
                        .checked_add(v.output)
                        .filter(|n| *n <= i64::MAX as u64),
                )
                .zip(
                    self.total
                        .checked_add(v.total)
                        .filter(|n| *n <= i64::MAX as u64),
                );
            if let Some(((p, o), t)) = totals {
                self.known += 1;
                self.prompt = p;
                self.output = o;
                self.total = t;
                match v
                    .cached
                    .and_then(|n| self.cached.checked_add(n))
                    .filter(|n| *n <= i64::MAX as u64)
                {
                    Some(cached) => self.cached = cached,
                    None => self.cache_valid = false,
                }
                match v
                    .cache_write
                    .and_then(|n| self.cache_write.checked_add(n))
                    .filter(|n| *n <= i64::MAX as u64)
                {
                    Some(write) => self.cache_write = write,
                    None => self.write_valid = false,
                }
            } else {
                self.valid = false;
            }
        } else {
            self.valid = false;
        }
    }
    fn apply(&self, audit: &mut Audit, state: &State) {
        if self.known > 0 {
            let mut value = json!({"prompt_tokens":self.prompt,"completion_tokens":self.output,"total_tokens":self.total});
            if self.cache_valid {
                value["cached_input_tokens"] = json!(self.cached);
            }
            if self.write_valid {
                value["cache_write_input_tokens"] = json!(self.cache_write);
            }
            audit.usage(&value);
        }
        if !self.valid
            || !state.pending.is_empty()
            || state
                .by_raw
                .values()
                .any(|v| !v.done && !v.binding.public_id.is_empty())
        {
            audit.mark_financial_usage_unknown("response_usage_incomplete");
        }
    }
}

async fn server_event(
    value: &mut Value,
    state: &mut State,
    scope: &Scope,
    caller: &str,
    usage: &mut Usage,
    event_mode: bool,
    collect_required: bool,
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
            required: HashSet::new(),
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
        if collect_required {
            entry.required = match value.pointer("/response/output") {
                Some(output) => required_inputs(output, false)?,
                None => HashSet::new(),
            };
        }
        usage.add(value);
    }
    record_calls(value, &mut state.calls, &mut state.approvals, event_mode)?;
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
    let deadline = Instant::now() + TOTAL;
    let mut state = State::new();
    let mut leases = ActiveLeases::default();
    let event_mode = gateway.config.traffic.websocket_events;
    let mut event_pending = HashMap::<String, crate::gateway::EventAdmission>::new();
    let mut event_active = HashMap::<String, crate::gateway::EventAdmission>::new();
    let mut steers = HashMap::<String, Steer>::new();
    let mut steer_bytes = 0usize;
    let mut seen_steer_ids = HashSet::<String>::new();
    let mut failed_without_id = HashSet::<String>::new();
    let mut output_items = HashMap::<String, String>::new();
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
                    required: HashSet::new(),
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
        deadline.min(Instant::now() + TIMEOUT),
    )
    .await
    .is_err()
    {
        audit.finish(503, "resource_lease_unavailable");
        return;
    }
    if prepare(&mut first, &mut state, &scope, &audit.caller, event_mode).is_err() {
        audit.finish(400, "responses_ws_invalid_event");
        return;
    }
    if !matches!(
        deadline_wait(deadline, dispatch.allows(&audit.caller)).await,
        Ok(true)
    ) {
        audit.finish(401, "invalid_api_key");
        return;
    }
    if !gateway.model_allowed(&audit.caller, &scope.alias) {
        audit.finish(404, "model_not_found");
        return;
    }
    if event_mode && !gateway.routing.dispatchable(&scope.candidate) {
        audit.finish(503, "upstream_account_unavailable");
        return;
    }
    if event_mode {
        match deadline_wait(
            deadline,
            crate::gateway::admit_websocket_event(gateway, &audit, &scope.candidate),
        )
        .await
        {
            Ok(Ok(permit)) => {
                event_pending.insert(lane(&first).unwrap_or_default(), permit);
            }
            Ok(Err(rejection)) => {
                let message = rejection.frame(&audit, &scope.candidate);
                let _ =
                    deadline_wait(deadline, client.send(ClientMessage::Text(message.into()))).await;
                audit.finish(rejection.status, rejection.code);
                return;
            }
            Err(()) => {
                audit.finish(503, "responses_ws_admission_timeout");
                return;
            }
        }
    }
    if !matches!(
        deadline_wait(deadline, dispatch.allows(&audit.caller)).await,
        Ok(true)
    ) || Instant::now() >= deadline
        || !gateway.model_allowed(&audit.caller, &scope.alias)
        || (event_mode && !gateway.routing.dispatchable(&scope.candidate))
    {
        event_pending.clear();
        audit.finish(404, "model_not_found");
        return;
    }
    if !matches!(
        deadline_wait(
            deadline,
            upstream.send(Message::Text(first.to_string().into()))
        )
        .await,
        Ok(Ok(()))
    ) {
        audit.finish(502, "responses_ws_upstream_error");
        return;
    }
    let mut usage = Usage::new();
    let mut activity = Instant::now() + IDLE;
    let mut outcome = (200, "responses_ws_closed");
    let mut lease_watch = tokio::time::interval(Duration::from_secs(1));
    lease_watch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = lease_watch.tick(), if !leases.resources.is_empty() || !steers.is_empty() => {
                if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                if !steers.is_empty() && (!matches!(deadline_wait(deadline, dispatch.allows(&audit.caller)).await, Ok(true)) || !gateway.model_allowed(&audit.caller, &scope.alias) || !gateway.routing.dispatchable(&scope.candidate)) { outcome=(503,"responses_ws_dispatch_unavailable"); break; }
            }
            _ = tokio::time::sleep_until(deadline.min(activity)) => { outcome=(200,"responses_ws_timeout"); break; }
            incoming=client.next() => {
                let Some(Ok(message))=incoming else { break; };
                activity=Instant::now()+IDLE;
                let output=match message {
                    ClientMessage::Text(text) => {
                        if !matches!(deadline_wait(deadline, dispatch.allows(&audit.caller)).await, Ok(true)) { outcome=(401,"invalid_api_key"); break; }
                        if !gateway.model_allowed(&audit.caller, &scope.alias) { outcome=(404,"model_not_found"); break; }
                        if text.len()>MAX_FRAME_BYTES { outcome=(400,"responses_ws_invalid_event"); break; }
                        let Ok(mut value)=serde_json::from_str::<Value>(&text) else { outcome=(400,"responses_ws_invalid_event"); break; };
                        if let Some(policy) = &scope.policy
                            && let Err((status, reason)) = policy.apply_frame(
                                crate::capabilities::Protocol::ResponsesWebSocket, &mut value, &audit)
                        {
                            outcome = (status, reason);
                            let message = crate::chat_request_policy::frame_error(status, reason, &audit.id);
                            let _ = deadline_wait(deadline, client.send(ClientMessage::Text(message.into()))).await;
                            break;
                        }
                        let is_steer = event_mode && value.get("type").and_then(Value::as_str) == Some("response.steer");
                        let create_lane = if event_mode && value.get("type").and_then(Value::as_str) == Some("response.create") { lane(&value).ok() } else { None };
                        let steer_lane = if is_steer {
                            value.get("previous_response_id").and_then(Value::as_str)
                                .and_then(|id| state.by_public.get(id))
                                .and_then(|raw| state.by_raw.get(raw))
                                .filter(|entry| !entry.done)
                                .map(|entry| entry.lane.clone())
                        } else { None };
                        if is_steer && steer_lane.is_none() { outcome=(400,"responses_ws_invalid_event"); break; }
                        let steer_size = if is_steer { value.get("input").map(|input| input.to_string().len()) } else { None };
                        if is_steer && steer_size.is_none_or(|size| !steer_capacity(steers.len(), steer_bytes, size)) {
                            let error = crate::gateway::EventRejection::busy("responses_ws_steer_capacity").frame(&audit, &scope.candidate);
                            if !matches!(deadline_wait(deadline, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        if is_steer && value.get("previous_response_id").and_then(Value::as_str).and_then(|id| state.by_public.get(id)).is_some_and(|raw| failed_without_id.contains(raw)) {
                            let error = crate::gateway::EventRejection::busy("responses_ws_steer_uncorrelated").frame(&audit, &scope.candidate);
                            if !matches!(deadline_wait(deadline, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        if let Some(lane) = &steer_lane && (steers.contains_key(lane) || state.pending.contains_key(lane)) {
                            let error = crate::gateway::EventRejection::busy("responses_ws_steer_pending").frame(&audit, &scope.candidate);
                            if !matches!(deadline_wait(deadline, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        if let Some(ref requested_lane) = create_lane
                            && let Some(parent) = value.get("previous_response_id").and_then(Value::as_str).and_then(|id| state.by_public.get(id))
                            && steers.iter().any(|(lane, steer)| &steer.parent == parent && lane != requested_lane)
                        {
                            let error = crate::gateway::EventRejection::busy("responses_ws_steer_wrong_lane").frame(&audit, &scope.candidate);
                            if !matches!(deadline_wait(deadline, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        let reuse = create_lane.as_ref().and_then(|lane| steers.get(lane)).is_some_and(|steer| {
                            steer.accepted && !steer.explicit_sent && value.get("previous_response_id").and_then(Value::as_str)
                                .and_then(|id| state.by_public.get(id)) == Some(&steer.parent)
                                && state.by_raw.get(&steer.parent).is_some_and(|parent| parent.done && matches_required_input(value.get("input"), steer.required.as_ref().unwrap_or(&parent.required)))
                                && value.get("input").is_none_or(|input| input != &steer.input
                                    && !input.as_array().is_some_and(|items| items.contains(&steer.input)
                                        || steer.input.as_array().is_some_and(|accepted| accepted.iter().any(|item| items.contains(item)))))
                        });
                        if let Some(ref lane) = create_lane
                            && state.pending.contains_key(lane) && !reuse
                        {
                            let error = crate::gateway::EventRejection::busy("responses_ws_lane_pending").frame(&audit, &scope.candidate);
                            if !matches!(deadline_wait(deadline, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        let parent_request = value.clone();
                        if reuse {
                            let lane = create_lane.as_ref().expect("reuse lane");
                            state.pending.remove(lane);
                            steers.get_mut(lane).expect("reuse steer").explicit_sent = true;
                        }
                        if prepare(&mut value,&mut state,&scope,&audit.caller,event_mode).is_err() { outcome=(400,"responses_ws_invalid_event"); break; }
                        if let Some(ref lane) = create_lane && !reuse {
                            if !gateway.routing.dispatchable(&scope.candidate) { outcome=(503,"upstream_account_unavailable"); break; }
                            match deadline_wait(deadline, crate::gateway::admit_websocket_event(gateway, &audit, &scope.candidate)).await {
                                Ok(Ok(permit)) => { event_pending.insert(lane.clone(), permit); }
                                Ok(Err(rejection)) => {
                                    state.pending.remove(lane);
                                    let error = rejection.frame(&audit, &scope.candidate);
                                    if !matches!(deadline_wait(deadline,client.send(ClientMessage::Text(error.into()))).await,Ok(Ok(()))) { break; }
                                    continue;
                                }
                                Err(()) => { outcome=(503,"responses_ws_admission_timeout"); break; }
                            }
                        }
                        if let Some(ref lane) = steer_lane {
                            if !gateway.routing.dispatchable(&scope.candidate) { outcome=(503,"upstream_account_unavailable"); break; }
                            let permit = match deadline_wait(deadline, crate::gateway::admit_websocket_event(gateway, &audit, &scope.candidate)).await {
                                Ok(Ok(permit)) => permit,
                                Ok(Err(rejection)) => {
                                    let error = rejection.frame(&audit, &scope.candidate);
                                    if !matches!(deadline_wait(deadline,client.send(ClientMessage::Text(error.into()))).await,Ok(Ok(()))) { break; }
                                    continue;
                                }
                                Err(()) => { outcome=(503,"responses_ws_admission_timeout"); break; }
                            };
                            let parent = value.get("previous_response_id").and_then(Value::as_str).expect("validated parent").to_owned();
                            let persist = state.by_raw.get(&parent).expect("validated parent").persist;
                            state.pending.insert(lane.clone(), Pending { persist, parent: Some(parent.clone()) });
                            event_pending.insert(lane.clone(), permit);
                            let bytes = steer_size.expect("validated steer size");
                            steer_bytes += bytes;
                            steers.insert(lane.clone(), Steer { parent, id: None, accepted: false, pending: false, input: parent_request["input"].clone(), bytes, explicit_sent: false, required: None });
                            crate::metrics::websocket_lifecycle("steer_admitted");
                        }
                        if protect_parent(&scope,&state,&parent_request,&mut leases,deadline.min(Instant::now()+TIMEOUT)).await.is_err() {
                            outcome=(503,"resource_lease_unavailable");break;
                        }
                        if event_mode && (create_lane.is_some() || steer_lane.is_some()) &&
                            (!matches!(deadline_wait(deadline, dispatch.allows(&audit.caller)).await, Ok(true)) || Instant::now() >= deadline || !gateway.model_allowed(&audit.caller, &scope.alias) || !gateway.routing.dispatchable(&scope.candidate)) {
                            outcome=(503,"responses_ws_dispatch_unavailable"); break;
                        }
                        Message::Text(value.to_string().into())
                    }
                    ClientMessage::Ping(v)=>Message::Ping(v), ClientMessage::Pong(v)=>Message::Pong(v), ClientMessage::Close(_)=>break,
                    ClientMessage::Binary(_)=>{outcome=(400,"responses_ws_invalid_event");break;}
                };
                if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                if !matches!(deadline_wait(deadline,upstream.send(output)).await,Ok(Ok(()))) { outcome=(502,"responses_ws_upstream_error"); break; }
            }
            incoming=upstream.next() => {
                if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                if !steers.is_empty() && (!matches!(deadline_wait(deadline, dispatch.allows(&audit.caller)).await, Ok(true)) || !gateway.model_allowed(&audit.caller, &scope.alias) || !gateway.routing.dispatchable(&scope.candidate)) { outcome=(503,"responses_ws_dispatch_unavailable"); break; }
                let mut released_lane = None;
                let output=match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if text.len()>MAX_FRAME_BYTES {outcome=(502,"responses_ws_upstream_error");break;}
                        let Ok(mut value)=serde_json::from_str::<Value>(&text) else {outcome=(502,"responses_ws_upstream_error");break;};
                        let kind = value.get("type").and_then(Value::as_str).unwrap_or("").to_owned();
                        let raw = value.pointer("/response/id").and_then(Value::as_str).map(str::to_owned);
                        let event_lane = lane(&value).ok();
                        let event_usage = value.pointer("/response/usage").and_then(crate::audit::validated_websocket_usage);
                        if event_mode && kind == "error" { outcome=(502,"responses_ws_upstream_error"); break; }
                        if event_mode && kind.starts_with("response.") && !matches!(kind.as_str(), "response.created" | "response.completed" | "response.incomplete" | "response.failed" | "response.steer.accepted" | "response.steer.pending" | "response.steer.failed") {
                            let Some(lane) = event_lane.as_ref() else { outcome=(502,"responses_ws_unexpected_response"); break; };
                            let mut active = event_active.keys().filter(|id| state.by_raw.get(*id).is_some_and(|entry| !entry.done && &entry.lane == lane));
                            let first = active.next();
                            let only = first.filter(|_| active.next().is_none());
                            let identified = value.get("response_id").or_else(|| value.pointer("/response/id"));
                            let owner = if let Some(id) = identified {
                                id.as_str().filter(|id| event_active.contains_key(*id) && state.by_raw.get(*id).is_some_and(|entry| !entry.done && &entry.lane == lane))
                            } else { only.map(String::as_str) };
                            let Some(owner) = owner else { outcome=(502,"responses_ws_unexpected_response"); break; };
                            let item = value.get("item_id").and_then(Value::as_str).or_else(|| value.pointer("/item/id").and_then(Value::as_str));
                            if item.is_none() && identified.is_none() { outcome=(502,"responses_ws_unexpected_response"); break; }
                            if let Some(item) = item {
                                if kind == "response.output_item.added" {
                                    if !valid_id(item) || output_items.len() >= MAX_IDS || output_items.insert(item.to_owned(), owner.to_owned()).is_some() { outcome=(502,"responses_ws_unexpected_response"); break; }
                                } else if output_items.get(item).is_none_or(|id| id != owner) { outcome=(502,"responses_ws_unexpected_response"); break; }
                            }
                        }
                        let mut failed_steer_lane = None;
                        if event_mode && matches!(kind.as_str(), "response.steer.accepted" | "response.steer.pending" | "response.steer.failed") {
                            let parent = value.pointer("/steer/previous_response_id").and_then(Value::as_str);
                            let steer_id = value.pointer("/steer/id").and_then(Value::as_str);
                            let Some(lane) = parent.and_then(|parent| steers.iter().find(|(_, steer)| steer.parent == parent).map(|(lane, _)| lane.clone())) else { outcome=(502,"responses_ws_invalid_steer_event"); break; };
                            if (kind != "response.steer.failed" || value.get("stream_id").is_some()) && event_lane.as_ref() != Some(&lane) { outcome=(502,"responses_ws_invalid_steer_event"); break; }
                            if kind == "response.steer.accepted" && steer_id.is_some_and(|id| seen_steer_ids.contains(id) || seen_steer_ids.len() >= MAX_IDS) { outcome=(502,"responses_ws_invalid_steer_event"); break; }
                            let steer = steers.get_mut(&lane).expect("matched steer");
                            match kind.as_str() {
                                "response.steer.accepted" if !steer.accepted && steer_id.is_some_and(valid_id) => { steer.id = steer_id.map(str::to_owned); seen_steer_ids.insert(steer.id.clone().expect("validated id")); steer.accepted = true; crate::metrics::websocket_lifecycle("steer_accepted"); }
                                "response.steer.pending" if steer.accepted && !steer.pending && steer.id.as_deref() == steer_id => {
                                    let Some(parent) = state.by_raw.get(&steer.parent).filter(|parent| parent.done) else { outcome=(502,"responses_ws_invalid_steer_event"); break; };
                                    let Ok(required) = value.get("required_input").ok_or(()).and_then(|v| required_inputs(v, true)) else { outcome=(502,"responses_ws_invalid_steer_event"); break; };
                                    if !parent.required.is_empty() && parent.required != required { outcome=(502,"responses_ws_invalid_steer_event"); break; }
                                    let extra = required.iter().filter(|(kind, id)| kind == "function_call_output" && !state.calls.contains(&id_key(id))).count();
                                    if state.calls.len().saturating_add(extra) > MAX_IDS { outcome=(502,"responses_ws_invalid_steer_event"); break; }
                                    for (kind, id) in &required { if kind == "function_call_output" { state.calls.insert(id_key(id)); } }
                                    let extra = required.iter().filter(|(kind, id)| kind == "mcp_approval_response" && !state.approvals.contains(&id_key(id))).count();
                                    if state.approvals.len().saturating_add(extra) > MAX_IDS { outcome=(502,"responses_ws_invalid_steer_event"); break; }
                                    for (kind, id) in &required { if kind == "mcp_approval_response" { state.approvals.insert(id_key(id)); } }
                                    steer.required = Some(required); steer.pending = true; crate::metrics::websocket_lifecycle("steer_pending");
                                }
                                "response.steer.failed" if ((steer.accepted && steer.id.as_deref() == steer_id) || (!steer.accepted && steer_id.is_none())) && value.pointer("/steer/input") == Some(&steer.input)
                                    && value.pointer("/error/type").and_then(Value::as_str) == Some("invalid_request_error")
                                    && value.pointer("/error/code").and_then(Value::as_str).is_some_and(valid_id)
                                    && value.pointer("/error/message").and_then(Value::as_str).is_some_and(|message| message.len() <= 8192)
                                    => { if !steer.accepted { failed_without_id.insert(steer.parent.clone()); } failed_steer_lane = Some(lane); crate::metrics::websocket_lifecycle("steer_failed"); }
                                _ => { outcome=(502,"responses_ws_invalid_steer_event"); break; }
                            }
                        }
                        if event_mode && kind == "response.created" {
                            let valid = event_lane.as_ref().zip(raw.as_ref()).is_some_and(|(lane, raw)| {
                                valid_id(raw) && state.pending.contains_key(lane) && event_pending.contains_key(lane)
                                    && !state.by_raw.contains_key(raw) && !event_active.contains_key(raw)
                                    && steers.get(lane).is_none_or(|steer| steer.accepted && value.pointer("/response/previous_response_id").and_then(Value::as_str) == Some(steer.parent.as_str()))
                            });
                            if !valid { outcome=(502,"responses_ws_unexpected_response"); break; }
                        }
                        if event_mode && matches!(kind.as_str(),"response.completed" | "response.incomplete" | "response.failed") {
                            let valid = raw.as_ref().is_some_and(|raw| {
                                event_active.contains_key(raw) && state.by_raw.get(raw).is_some_and(|entry| {
                                    !entry.done && event_lane.as_ref() == Some(&entry.lane)
                                })
                            });
                            if !valid { outcome=(502,"responses_ws_unexpected_response"); break; }
                        }
                        let collect_required = event_mode && raw.as_ref().is_some_and(|id| steers.values().any(|steer| &steer.parent == id));
                        if !matches!(deadline_wait(deadline, server_event(&mut value,&mut state,&scope,&audit.caller,&mut usage,event_mode,collect_required)).await, Ok(Ok(()))) {outcome=(502,"responses_ws_upstream_error");break;}
                        if event_mode && kind == "response.created" {
                            let Some(lane) = event_lane else {outcome=(502,"responses_ws_upstream_error");break;};
                            let Some(raw) = raw.clone() else {outcome=(502,"responses_ws_upstream_error");break;};
                            if value.pointer("/response/output").and_then(Value::as_array).is_some_and(|items| items.iter().filter_map(|item| item.get("id").and_then(Value::as_str)).any(|id| !valid_id(id) || output_items.len() >= MAX_IDS || output_items.insert(id.to_owned(),raw.clone()).is_some())) { outcome=(502,"responses_ws_unexpected_response"); break; }
                            let Some(permit) = event_pending.remove(&lane) else {outcome=(502,"responses_ws_unexpected_response");break;};
                            if event_active.insert(raw,permit).is_some() {outcome=(502,"responses_ws_unexpected_response");break;}
                            if let Some(steer) = steers.remove(&lane) { steer_bytes -= steer.bytes; crate::metrics::websocket_lifecycle("steer_committed"); }
                        }
                        if let Some(lane) = failed_steer_lane {
                            let Some(steer) = steers.remove(&lane) else { outcome=(502,"responses_ws_invalid_steer_event"); break; };
                            steer_bytes -= steer.bytes;
                            if !steer.explicit_sent {
                                state.pending.remove(&lane);
                                if let Some(mut permit) = event_pending.remove(&lane) { permit.settle(Some(0), Some(0)); }
                                released_lane = Some(lane);
                            }
                        }
                        if event_mode && matches!(kind.as_str(),"response.completed" | "response.incomplete" | "response.failed") {
                            let Some(raw) = raw else {outcome=(502,"responses_ws_upstream_error");break;};
                            let Some(mut permit) = event_active.remove(&raw) else {outcome=(502,"responses_ws_unexpected_response");break;};
                            if let Some(usage) = event_usage { permit.settle(Some(usage.input), Some(usage.output)); }
                        }
                        if !leases.live() { outcome=(503,"resource_lease_unavailable"); break; }
                        released_lane = released_lane.or_else(|| match value.get("type").and_then(Value::as_str) {
                            Some("response.completed" | "response.incomplete" | "response.failed") => value
                                .pointer("/response/id").and_then(Value::as_str)
                                .and_then(|id| state.by_public.get(id))
                                .and_then(|raw| state.by_raw.get(raw))
                                .map(|entry| entry.lane.clone()),
                            Some("error") => lane(&value).ok(),
                            _ => None,
                        });
                        audit.first_byte(); activity=Instant::now()+IDLE;
                        ClientMessage::Text(value.to_string().into())
                    }
                    Some(Ok(Message::Ping(v)))=>ClientMessage::Ping(v), Some(Ok(Message::Pong(v)))=>ClientMessage::Pong(v),
                    Some(Ok(Message::Close(_)))=>break,
                    _=>{outcome=(502,"responses_ws_upstream_error");break;}
                };
                if !matches!(deadline_wait(deadline,client.send(output)).await,Ok(Ok(()))) {outcome=(499,"responses_ws_client_closed");break;}
                if let Some(lane) = released_lane
                    && !state.pending.contains_key(&lane)
                    && !state.by_raw.values().any(|entry| entry.lane == lane && !entry.done)
                {
                    leases.release_lane(&lane);
                }
            }
        }
    }
    if !steers.is_empty() {
        crate::metrics::websocket_lifecycle("steer_unknown_closed");
    }
    usage.apply(&mut audit, &state);
    let close_timeout = Duration::from_millis(500);
    let _ = tokio::join!(
        timeout(close_timeout, upstream.close(None)),
        timeout(close_timeout, client.close())
    );
    drop(upstream);
    drop(client);
    drop(event_pending);
    drop(event_active);
    drop(leases);
    drop(audit.scheduler_guard.take());
    if audit.finish_durable(outcome.0, outcome.1).await.is_err() {
        tracing::error!(event="usage_commit_unavailable", request_id=%audit.id, protocol="responses_websocket");
    }
}

#[cfg(test)]
mod steer_tests {
    use super::*;

    #[test]
    fn steer_accepts_only_user_messages_and_public_content_shapes() {
        assert!(valid_steer_input(&json!("change direction")));
        assert!(valid_steer_input(
            &json!([{"role":"user","content":[{"type":"input_text","text":"hello"}]}])
        ));
        assert!(valid_steer_input(
            &json!([{"role":"user","content":[{"type":"input_image","image_url":"https://example.test/image.png"}]}])
        ));
        assert!(valid_steer_input(
            &json!([{"role":"user","content":[{"type":"input_file","file_data":"data:application/pdf;base64,YWJj","filename":"a.pdf"}]}])
        ));
        assert!(!valid_steer_input(&json!([])));
        assert!(!valid_steer_input(
            &json!([{"role":"assistant","content":"not user"}])
        ));
        assert!(!valid_steer_input(
            &json!([{"type":"function_call_output","role":"user","content":"x"}])
        ));
        assert!(!valid_steer_input(
            &json!([{"role":"user","content":[{"type":"input_text","text":"x","model":"other"}]}])
        ));
        assert!(!valid_steer_input(
            &json!([{"role":"user","content":[{"type":"input_file","file_id":"foreign"}]}])
        ));
        let parts: Vec<Value> = (0..256)
            .map(|_| json!({"type":"input_text","text":"x"}))
            .collect();
        assert!(!valid_steer_input(
            &json!([{"role":"user","content":parts}])
        ));
    }

    #[test]
    fn steer_capacity_enforces_count_and_total_bytes() {
        assert!(steer_capacity(15, MAX_STEER_BYTES - 1, 1));
        assert!(!steer_capacity(16, 0, 1));
        assert!(!steer_capacity(1, MAX_STEER_BYTES - 1, 2));
        assert!(!steer_capacity(1, usize::MAX, 1));
        assert!(steer_capacity(0, 0, MAX_STEER_BYTES));
    }

    #[test]
    fn actual_redis_lease_exceeds_responses_session_and_cleanup_window() {
        let source = include_str!("distributed_traffic.rs");
        let ttl_ms: u64 = source
            .split("local ttl = ")
            .nth(1)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            TOTAL + TIMEOUT + Duration::from_secs(6) + Duration::from_millis(500)
                < Duration::from_millis(ttl_ms)
        );
    }

    #[test]
    fn invalid_response_usage_retains_earlier_known_counts() {
        let mut usage = Usage::new();
        usage.add(
            &json!({"response":{"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}),
        );
        usage.add(
            &json!({"response":{"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":5}}}),
        );
        assert_eq!(
            (usage.known, usage.prompt, usage.output, usage.total),
            (1, 2, 3, 5)
        );
        assert!(!usage.valid);
    }

    #[test]
    fn continuation_requires_exact_tool_results_and_approvals() {
        let required = required_inputs(
            &json!([
                {"type":"function_call","call_id":"call-1"},
                {"type":"mcp_approval_request","id":"approval-1"}
            ]),
            false,
        )
        .unwrap();
        let valid = json!([
            {"type":"function_call_output","call_id":"call-1","output":"done"},
            {"type":"mcp_approval_response","approval_request_id":"approval-1","approve":true},
            {"role":"user","content":"continue"}
        ]);
        assert!(matches_required_input(Some(&valid), &required));
        assert!(!matches_required_input(None, &required));
        assert!(!matches_required_input(Some(&json!("continue")), &required));
        assert!(!matches_required_input(
            Some(&json!([{"type":"function_call_output","call_id":"wrong","output":"done"}])),
            &required
        ));
        assert!(!matches_required_input(
            Some(&json!([
                {"type":"function_call_output","call_id":"call-1","output":"a"},
                {"type":"function_call_output","call_id":"call-1","output":"b"},
                {"type":"mcp_approval_response","approval_request_id":"approval-1","approve":true}
            ])),
            &required
        ));
    }

    #[test]
    fn native_approval_ids_use_fixed_keys_without_new_wire_restrictions() {
        let long = format!("{}\u{1}", "approval".repeat(1000));
        let mut calls = HashSet::new();
        let mut approvals = HashSet::new();
        let event = json!({"type":"mcp_approval_request","id":long.clone()});
        record_calls(&event, &mut calls, &mut approvals, false).unwrap();
        assert!(approvals.contains(&id_key(&long)));
        assert_eq!(std::mem::size_of::<IdKey>(), 32);
        assert!(valid_input_refs(
            &json!({"type":"mcp_approval_response","approval_request_id":long,"approve":true}),
            &calls,
            &approvals
        ));
        assert!(record_calls(&event, &mut calls, &mut approvals, true).is_err());
    }
}
