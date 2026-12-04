use crate::{
    audit::Audit,
    capabilities::{Input, Profile, Protocol},
    chat_request_policy::{Policy, frame_error},
};
use axum::{
    extract::ws::{Message as ClientMessage, WebSocket},
    http::StatusCode,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, time::Duration};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{
        self,
        client::IntoClientRequest,
        protocol::{Message, WebSocketConfig},
    },
};

pub const MAX_FRAME_BYTES: usize = 1024 * 1024;
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_SESSION: Duration = Duration::from_secs(30 * 60);
const MAX_IDS: usize = 4096;
pub type Upstream = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn valid_realtime_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
}

fn has_input_transcription(session: &Value) -> bool {
    session
        .get("input_audio_transcription")
        .is_some_and(|value| !value.is_null())
        || session
            .pointer("/audio/input/transcription")
            .is_some_and(|value| !value.is_null())
}
pub(crate) type IdKey = [u8; 32];

pub(crate) fn id_key(id: &str) -> IdKey {
    let mut result = [0u8; 32];
    result.copy_from_slice(&Sha256::digest(id.as_bytes()));
    result
}

pub(crate) async fn deadline_wait<T>(
    end: Instant,
    future: impl std::future::Future<Output = T>,
) -> Result<T, ()> {
    if Instant::now() >= end {
        return Err(());
    }
    let result = timeout_at(end.min(Instant::now() + WRITE_TIMEOUT), future)
        .await
        .map_err(|_| ())?;
    if Instant::now() >= end {
        return Err(());
    }
    Ok(result)
}

fn phase_deadline(
    end: Instant,
    cancel: Option<Instant>,
    ack: Option<Instant>,
    vad: Option<Instant>,
) -> Instant {
    end.min(cancel.unwrap_or(end))
        .min(ack.unwrap_or(end))
        .min(vad.unwrap_or(end))
}

#[derive(Debug)]
pub enum ConnectError {
    Timeout,
    Status(StatusCode),
    Transport,
}

pub async fn connect(
    req: reqwest::Request,
    deadline: Instant,
    policy: Option<&crate::egress::Policy>,
) -> Result<Upstream, ConnectError> {
    let mut url = req.url().clone();
    let scheme = match url.scheme() {
        "https" => "wss",
        "http" => "ws",
        _ => return Err(ConnectError::Transport),
    };
    url.set_scheme(scheme)
        .map_err(|_| ConnectError::Transport)?;
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|_| ConnectError::Transport)?;
    for (name, value) in req.headers() {
        let name_str = name.as_str();
        if name_str == "authorization"
            || name_str == "date"
            || name_str == "traceparent"
            || name_str == "tracestate"
            || name_str.starts_with("x-amz-")
        {
            request.headers_mut().append(name.clone(), value.clone());
        }
    }
    let mut config = WebSocketConfig::default();
    config.max_frame_size = Some(MAX_FRAME_BYTES);
    config.max_message_size = Some(MAX_FRAME_BYTES);
    config.write_buffer_size = 16 * 1024;
    config.max_write_buffer_size = MAX_FRAME_BYTES + 64 * 1024;
    let connect = async {
        if let Some(policy) = policy {
            let stream = policy
                .connect(req.url())
                .await
                .map_err(tungstenite::Error::Io)?;
            tokio_tungstenite::client_async_tls_with_config(request, stream, Some(config), None)
                .await
        } else {
            tokio_tungstenite::connect_async_with_config(request, Some(config), false).await
        }
    };
    match timeout_at(deadline, connect).await {
        Err(_) => Err(ConnectError::Timeout),
        Ok(Err(tungstenite::Error::Http(response))) => Err(ConnectError::Status(response.status())),
        Ok(Err(_)) => Err(ConnectError::Transport),
        Ok(Ok((socket, _))) => Ok(socket),
    }
}

fn only(value: &Value, fields: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().all(|key| fields.contains(&key.as_str())))
}
fn tools(value: &Value, permitted: bool) -> bool {
    value.as_array().is_some_and(|items| {
        items.iter().all(|item| {
            permitted
                && only(
                    item,
                    &["type", "name", "description", "parameters", "strict"],
                )
                && item.get("type").and_then(Value::as_str) == Some("function")
                && item
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        })
    })
}
fn contains_model(value: &Value) -> bool {
    match value {
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key == "model" || contains_model(value)),
        Value::Array(items) => items.iter().any(contains_model),
        _ => false,
    }
}
fn contains_kind(value: &Value, kind: &str) -> bool {
    match value {
        Value::Object(map) => {
            map.get("type").and_then(Value::as_str) == Some(kind)
                || map.values().any(|v| contains_kind(v, kind))
        }
        Value::Array(items) => items.iter().any(|v| contains_kind(v, kind)),
        _ => false,
    }
}
fn item_audio(
    value: &Value,
    audio: &mut crate::realtime_audio::Audio,
    input: bool,
) -> Result<(), ()> {
    fn collect<'a>(value: &'a Value, parts: &mut Vec<&'a Value>) {
        match value {
            Value::Object(map) => {
                if matches!(
                    map.get("type").and_then(Value::as_str),
                    Some("input_audio" | "output_audio" | "audio")
                ) && let Some(data) = map.get("audio").filter(|v| !v.is_null())
                {
                    parts.push(data);
                }
                for (key, child) in map {
                    if key != "audio" {
                        collect(child, parts);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    collect(item, parts);
                }
            }
            _ => {}
        }
    }
    let mut parts = Vec::new();
    collect(value, &mut parts);
    if input {
        audio.input_parts(&parts)
    } else {
        audio.output_parts(&parts)
    }
}
fn contains_foreign_reference(value: &Value, owned: &HashSet<IdKey>) -> bool {
    match value {
        Value::Object(map) => map.iter().any(|(key, value)| match key.as_str() {
            "item_id" | "previous_item_id" | "response_id" => {
                !value.is_null() && !value.as_str().is_some_and(|id| owned.contains(&id_key(id)))
            }
            "previous_response_id"
            | "conversation_id"
            | "session_id"
            | "file_id"
            | "vector_store_id"
            | "vector_store_ids" => true,
            _ => contains_foreign_reference(value, owned),
        }),
        Value::Array(items) => items.iter().any(|v| contains_foreign_reference(v, owned)),
        _ => false,
    }
}
fn item(value: &Value, profile: &Profile, calls: &HashSet<IdKey>) -> bool {
    if !value.is_object() {
        return false;
    }
    match value.get("type").and_then(Value::as_str) {
        Some("message") => {
            only(value, &["type", "role", "content", "status"])
                && matches!(
                    value.get("role").and_then(Value::as_str),
                    Some("user" | "assistant" | "system")
                )
                && value
                    .get("content")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| {
                        parts
                            .iter()
                            .all(|part| match part.get("type").and_then(Value::as_str) {
                                Some("input_text" | "text") => {
                                    profile.inputs.contains(&Input::Text)
                                        && only(part, &["type", "text"])
                                        && part.get("text").is_some_and(Value::is_string)
                                }
                                Some("input_audio") => {
                                    profile.inputs.contains(&Input::Audio)
                                        && only(part, &["type", "audio", "transcript"])
                                }
                                Some("input_image") => {
                                    profile.inputs.contains(&Input::Image)
                                        && only(part, &["type", "image_url", "detail"])
                                        && part.get("image_url").is_some_and(Value::is_string)
                                }
                                _ => false,
                            })
                    })
        }
        Some("function_call_output") => {
            profile.tools
                && only(value, &["type", "call_id", "output", "status"])
                && value
                    .get("call_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| calls.contains(&id_key(id)))
                && value.get("output").is_some_and(Value::is_string)
        }
        _ => false,
    }
}
fn settings(
    value: &mut Value,
    profile: &Profile,
    alias: &str,
    upstream_model: &str,
    response: bool,
    calls: &HashSet<IdKey>,
) -> bool {
    let allowed: &[&str] = if response {
        &[
            "model",
            "output_modalities",
            "modalities",
            "instructions",
            "tools",
            "tool_choice",
            "temperature",
            "max_output_tokens",
            "conversation",
            "input",
        ]
    } else {
        &[
            "type",
            "model",
            "output_modalities",
            "modalities",
            "instructions",
            "tools",
            "tool_choice",
            "temperature",
            "max_output_tokens",
            "audio",
            "input_audio_format",
            "output_audio_format",
            "input_audio_transcription",
            "turn_detection",
            "voice",
        ]
    };
    if !only(value, allowed) {
        return false;
    }
    if let Some(model) = value.get_mut("model") {
        if model.as_str() != Some(alias) {
            return false;
        }
        *model = Value::String(upstream_model.to_owned());
    }
    for key in ["modalities", "output_modalities"] {
        if let Some(modalities) = value.get(key)
            && !modalities.as_array().is_some_and(|v| {
                v.iter().all(|v| match v.as_str() {
                    Some("text") => profile.inputs.contains(&Input::Text),
                    Some("audio") => profile.inputs.contains(&Input::Audio),
                    _ => false,
                })
            })
        {
            return false;
        }
    }
    for key in [
        "audio",
        "input_audio_format",
        "output_audio_format",
        "input_audio_transcription",
        "turn_detection",
        "voice",
    ] {
        if value.get(key).is_some_and(|v| !v.is_null()) && !profile.inputs.contains(&Input::Audio) {
            return false;
        }
    }
    for path in ["/audio/input/transport", "/audio/output/transport"] {
        if let Some(transport) = value.pointer(path) {
            match transport.as_str() {
                Some("json") => {}
                Some("binary") if profile.binary_audio => {}
                _ => return false,
            }
        }
    }
    if value
        .get("tools")
        .is_some_and(|v| !v.is_null() && !tools(v, profile.tools))
    {
        return false;
    }
    if let Some(choice) = value.get("tool_choice").filter(|v| !v.is_null()) {
        let allowed = match choice {
            Value::String(s) => {
                matches!(s.as_str(), "none" | "auto" | "required") && (s == "none" || profile.tools)
            }
            Value::Object(_) => {
                profile.tools
                    && only(choice, &["type", "name"])
                    && choice.get("type").and_then(Value::as_str) == Some("function")
                    && choice.get("name").is_some_and(Value::is_string)
            }
            _ => false,
        };
        if !allowed {
            return false;
        }
    }
    if value
        .get("conversation")
        .is_some_and(|v| !v.is_null() && v != "none" && v != "auto")
    {
        return false;
    }
    if let Some(input) = value.get("input")
        && !input
            .as_array()
            .is_some_and(|items| items.iter().all(|v| item(v, profile, calls)))
    {
        return false;
    }
    value.as_object().is_some_and(|object| {
        !object
            .iter()
            .any(|(key, value)| key != "model" && contains_model(value))
    })
}
fn client_event(
    value: &mut Value,
    profile: &Profile,
    alias: &str,
    upstream_model: &str,
    calls: &HashSet<IdKey>,
    owned: &HashSet<IdKey>,
) -> bool {
    if contains_foreign_reference(value, owned) {
        return false;
    }
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    match kind.as_str() {
        "session.update" => {
            only(value, &["type", "event_id", "session"])
                && value
                    .get_mut("session")
                    .is_some_and(|s| settings(s, profile, alias, upstream_model, false, calls))
        }
        "response.create" => {
            only(value, &["type", "event_id", "response"])
                && value
                    .get_mut("response")
                    .is_none_or(|s| settings(s, profile, alias, upstream_model, true, calls))
        }
        "conversation.item.create" => {
            only(value, &["type", "event_id", "item", "previous_item_id"])
                && value.get("item").is_some_and(|v| item(v, profile, calls))
        }
        "input_audio_buffer.append" => {
            profile.inputs.contains(&Input::Audio)
                && only(value, &["type", "event_id", "audio"])
                && value.get("audio").is_some_and(Value::is_string)
        }
        "input_audio_buffer.commit" | "input_audio_buffer.clear" => {
            profile.inputs.contains(&Input::Audio) && only(value, &["type", "event_id"])
        }
        "response.cancel" => only(value, &["type", "event_id", "response_id"]),
        "conversation.item.delete" | "conversation.item.retrieve" => {
            only(value, &["type", "event_id", "item_id"])
                && value.get("item_id").is_some_and(Value::is_string)
        }
        "conversation.item.truncate" => {
            profile.inputs.contains(&Input::Audio)
                && only(
                    value,
                    &[
                        "type",
                        "event_id",
                        "item_id",
                        "content_index",
                        "audio_end_ms",
                    ],
                )
                && value.get("item_id").is_some_and(Value::is_string)
                && value.get("content_index").and_then(Value::as_u64).is_some()
                && value.get("audio_end_ms").and_then(Value::as_u64).is_some()
        }
        _ => false,
    }
}

#[derive(Default)]
struct Usage {
    prompt: u64,
    completion: u64,
    total: u64,
    cached: u64,
    cache_write: u64,
    known: usize,
    valid: bool,
    cache_valid: bool,
    write_valid: bool,
    ids: HashSet<IdKey>,
    open: HashSet<IdKey>,
    pending: usize,
}
impl Usage {
    fn new() -> Self {
        Self {
            valid: true,
            cache_valid: true,
            write_valid: true,
            ..Self::default()
        }
    }
    fn event(&mut self, value: &Value, strict: bool) -> Result<(), ()> {
        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "response.created" {
            let id = value
                .pointer("/response/id")
                .and_then(Value::as_str)
                .filter(|id| !strict || valid_realtime_id(id))
                .ok_or(())?;
            let id = id_key(id);
            if self.open.len() + self.ids.len() >= MAX_IDS
                || self.ids.contains(&id)
                || !self.open.insert(id)
            {
                return Err(());
            }
            self.pending = self.pending.saturating_sub(1);
        }
        if kind != "response.done" {
            return Ok(());
        }
        let response = value.get("response").ok_or(())?;
        let terminal = matches!(
            response.get("status").and_then(Value::as_str),
            Some("completed" | "cancelled" | "failed" | "incomplete")
        );
        if strict && !terminal {
            return Err(());
        }
        let id = response
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !strict || valid_realtime_id(id))
            .ok_or(())?;
        let id = id_key(id);
        if !self.open.remove(&id) || !self.ids.insert(id) {
            return Err(());
        }
        if !terminal {
            self.valid = false;
            return Ok(());
        }
        let usage = response
            .get("usage")
            .and_then(crate::audit::validated_websocket_usage);
        if let Some(usage) = usage {
            let sums = self
                .prompt
                .checked_add(usage.input)
                .filter(|v| *v <= i64::MAX as u64)
                .zip(
                    self.completion
                        .checked_add(usage.output)
                        .filter(|v| *v <= i64::MAX as u64),
                )
                .zip(
                    self.total
                        .checked_add(usage.total)
                        .filter(|v| *v <= i64::MAX as u64),
                );
            if let Some(((p, c), t)) = sums {
                self.known += 1;
                self.prompt = p;
                self.completion = c;
                self.total = t;
                match usage
                    .cached
                    .and_then(|n| self.cached.checked_add(n))
                    .filter(|v| *v <= i64::MAX as u64)
                {
                    Some(cached) => self.cached = cached,
                    None => self.cache_valid = false,
                }
                match usage
                    .cache_write
                    .and_then(|n| self.cache_write.checked_add(n))
                    .filter(|v| *v <= i64::MAX as u64)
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
        Ok(())
    }
    fn apply(&self, audit: &mut Audit) {
        if self.known > 0 {
            let mut value = json!({"prompt_tokens":self.prompt,"completion_tokens":self.completion,"total_tokens":self.total});
            if self.cache_valid {
                value["cached_input_tokens"] = json!(self.cached);
            }
            if self.write_valid {
                value["cache_write_input_tokens"] = json!(self.cache_write);
            }
            audit.usage(&value);
        }
        if !self.valid || !self.open.is_empty() || self.pending != 0 {
            audit.mark_financial_usage_unknown("response_usage_incomplete");
        }
    }
}

pub struct Session {
    pub profile: Profile,
    pub alias: String,
    pub upstream_model: String,
    pub candidate: crate::routing::Candidate,
    pub policy: Option<Policy>,
}

pub async fn relay(
    mut client: WebSocket,
    mut upstream: Upstream,
    mut audit: Audit,
    session: Session,
    gateway: &crate::gateway::Gateway,
    dispatch: crate::auth::DispatchAuth<'_>,
) {
    let Session {
        mut profile,
        alias,
        upstream_model,
        candidate,
        policy,
    } = session;
    let event_mode = gateway.config.traffic.websocket_events;
    if event_mode {
        profile.binary_audio = false;
    }
    let audio_mode = event_mode && profile.inputs.contains(&Input::Audio);
    let mut audio = crate::realtime_audio::Audio::new();
    let mut audio_ack_deadline: Option<Instant> =
        audio_mode.then(|| Instant::now() + WRITE_TIMEOUT);
    let mut vad_deadline: Option<Instant> = None;
    let mut initial_session: Option<Value> = None;
    let mut control_event_ids = HashSet::<String>::new();
    let mut automatic_waiting = false;
    let mut cancel_unbound = false;
    let mut event_pending: Option<crate::gateway::EventAdmission> = None;
    let mut event_active: Option<(String, crate::gateway::EventAdmission)> = None;
    let mut cancel_deadline: Option<Instant> = None;
    let mut calls = HashSet::<IdKey>::new();
    let mut owned = HashSet::<IdKey>::new();
    let mut usage = Usage::new();
    let end = Instant::now() + MAX_SESSION;
    let mut outcome = (200, "realtime_closed");
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(end) => { outcome=(200,"realtime_timeout"); break; }
            _ = async { if let Some(deadline) = cancel_deadline { tokio::time::sleep_until(deadline).await } }, if cancel_deadline.is_some() => { outcome=(502,"realtime_cancel_timeout"); break; }
            _ = async { if let Some(deadline) = audio_ack_deadline { tokio::time::sleep_until(deadline).await } }, if audio_ack_deadline.is_some() => { outcome=(502,"realtime_session_ack_timeout"); break; }
            _ = async { if let Some(deadline) = vad_deadline { tokio::time::sleep_until(deadline).await } }, if vad_deadline.is_some() => { outcome=(502,"realtime_vad_commit_timeout"); break; }
            incoming = client.next(), if !audio_mode || !audio.client_blocked() => {
                let Some(Ok(message)) = incoming else { break; };
                if Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) { outcome=(502,"realtime_control_timeout"); break; }
                let send = match message {
                    ClientMessage::Text(text) => {
                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), dispatch.allows(&audit.caller)).await, Ok(true)) { outcome=(401,"invalid_api_key"); break; }
                        if text.len() > MAX_FRAME_BYTES { outcome=(400,"realtime_invalid_event"); break; }
                        let Ok(mut value) = serde_json::from_str::<Value>(&text) else { outcome=(400,"realtime_invalid_event"); break; };
                        if !client_event(&mut value,&profile,&alias,&upstream_model,&calls,&owned) { outcome=(400,"realtime_invalid_event"); break; }
                        if let Some(policy) = &policy
                            && let Err((status, reason)) = policy.apply_frame(Protocol::Realtime, &mut value, &audit)
                        {
                            outcome = (status, reason);
                            let message = frame_error(status, reason, &audit.id);
                            let _ = deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(ClientMessage::Text(message.into()))).await;
                            break;
                        }
                        let kind_owned = value.get("type").and_then(Value::as_str).map(str::to_owned);
                        let kind = kind_owned.as_deref();
                        if !event_mode && kind == Some("session.update") && value.get("session").is_some_and(has_input_transcription) {
                            audit.mark_financial_usage_unknown("auxiliary_transcription_unmetered");
                        }
                        if audio_mode {
                            if kind == Some("session.update") {
                                match audio.update(value.get_mut("session").expect("validated session")) {
                                    Ok(true) => audio_ack_deadline = Some(Instant::now() + WRITE_TIMEOUT),
                                    Ok(false) => {
                                        let Some(mut session) = audio.public_session(None) else { outcome=(502,"realtime_invalid_session"); break; };
                                        if let Some(model) = session.get_mut("model") { *model = json!(alias); }
                                        let event = json!({"type":"session.updated", "event_id":format!("evt_sluice_{}", uuid::Uuid::new_v4().simple()), "session":session});
                                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(ClientMessage::Text(event.to_string().into()))).await, Ok(Ok(()))) { outcome=(499,"realtime_client_closed"); break; }
                                        continue;
                                    }
                                    Err(()) => { outcome=(400,"realtime_invalid_audio_session"); break; }
                                }
                            } else if !audio.ready() { outcome=(400,"realtime_session_not_ready"); break; }
                            let audio_result = match kind {
                                Some("input_audio_buffer.append") => audio.input(&value["audio"], true),
                                Some("input_audio_buffer.commit") => audio.manual(),
                                Some("input_audio_buffer.clear") => audio.request_clear(),
                                Some("conversation.item.create" | "response.create") => item_audio(&value, &mut audio, true),
                                _ => Ok(()),
                            };
                            if audio_result.is_err() { crate::metrics::websocket_lifecycle("audio_rejected"); outcome=(400,"realtime_audio_limit"); break; }
                            if matches!(kind, Some("input_audio_buffer.commit" | "input_audio_buffer.clear")) { audio_ack_deadline = Some(Instant::now() + WRITE_TIMEOUT); }
                        }
                        if kind == Some("response.create") && !gateway.model_allowed(&audit.caller, &alias) { outcome=(404,"model_not_found"); break; }
                        if event_mode && kind == Some("response.create") {
                            if event_pending.is_some() || event_active.is_some() || automatic_waiting {
                                let error = crate::gateway::EventRejection::busy("realtime_response_in_progress").frame(&audit, &candidate);
                                if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                                continue;
                            }
                            if !gateway.routing.dispatchable(&candidate) { outcome=(503,"upstream_account_unavailable"); break; }
                            match deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), crate::gateway::admit_websocket_event(gateway, &audit, &candidate)).await {
                                Ok(Ok(permit)) => event_pending = Some(permit),
                                Ok(Err(rejection)) => {
                                    let error = rejection.frame(&audit, &candidate);
                                    if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                                    continue;
                                }
                                Err(()) => { outcome=(503,"realtime_admission_timeout"); break; }
                            }
                        }
                        if event_mode && kind == Some("response.cancel") {
                            let id = value.get("response_id").filter(|v| !v.is_null());
                            let matches = match &event_active {
                                Some((active, _)) => id.is_none_or(|id| id.as_str() == Some(active.as_str())),
                                None => event_pending.is_some() && id.is_none(),
                            };
                            if matches { cancel_deadline.get_or_insert(Instant::now() + WRITE_TIMEOUT); }
                        }
                        if kind == Some("response.create") {
                            if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), dispatch.allows(&audit.caller)).await, Ok(true)) || Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) || !gateway.model_allowed(&audit.caller, &alias) || (event_mode && !gateway.routing.dispatchable(&candidate)) { drop(event_pending.take()); outcome=(503,"realtime_dispatch_unavailable"); break; }
                            if usage.pending >= MAX_IDS { outcome=(400,"realtime_limit"); break; }
                            usage.pending += 1;
                        }
                        Message::Text(value.to_string().into())
                    }
                    ClientMessage::Close(_) => break,
                    ClientMessage::Ping(v) => Message::Ping(v),
                    ClientMessage::Pong(v) => Message::Pong(v),
                    ClientMessage::Binary(data) if profile.binary_audio && data.len() <= MAX_FRAME_BYTES => {
                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), dispatch.allows(&audit.caller)).await, Ok(true)) { outcome=(401,"invalid_api_key"); break; }
                        Message::Binary(data)
                    }
                    ClientMessage::Binary(_) => { outcome=(400,"realtime_invalid_event"); break; }
                };
                if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), upstream.send(send)).await, Ok(Ok(()))) { outcome=(502,"realtime_upstream_error"); break; }
            }
            incoming = upstream.next() => {
                if Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) { outcome=(502,"realtime_control_timeout"); break; }
                let message = match incoming { Some(Ok(message)) => message, Some(Err(_)) => {outcome=(502,"realtime_upstream_error"); break;}, None => {outcome=(502,"realtime_upstream_closed"); break;} };
                let send = match message {
                    Message::Text(text) => {
                        if text.len() > MAX_FRAME_BYTES { outcome=(502,"realtime_upstream_error"); break; }
                        let Ok(mut value) = serde_json::from_str::<Value>(&text) else { outcome=(502,"realtime_upstream_error"); break; };
                        let kind_owned = value.get("type").and_then(Value::as_str).unwrap_or("").to_owned();
                        let kind = kind_owned.as_str();
                        if !event_mode && ((matches!(kind, "session.created" | "session.updated") && value.get("session").is_some_and(has_input_transcription)) || kind.contains("input_audio_transcription")) {
                            audit.mark_financial_usage_unknown("auxiliary_transcription_unmetered");
                        }
                        if event_mode && ["/response_id", "/item_id", "/previous_item_id", "/call_id", "/item/id", "/item/call_id", "/response/id"].iter().any(|path| value.pointer(path).is_some_and(|id| !id.is_null() && id.as_str().is_none_or(|id| !valid_realtime_id(id)))) { outcome=(502,"realtime_invalid_event"); break; }
                        if audio_mode {
                            if kind.contains("input_audio_transcription") {
                                audio.unexpected_transcription();
                                outcome=(502,"realtime_unexpected_transcription");
                                break;
                            }
                            match kind {
                                "session.created" => {
                                    let Some(id) = value.get("event_id").and_then(Value::as_str).filter(|id| valid_realtime_id(id)) else { outcome=(502,"realtime_invalid_session_ack"); break; };
                                    if control_event_ids.len() >= MAX_IDS || !control_event_ids.insert(id.to_owned()) { outcome=(502,"realtime_invalid_session_ack"); break; }
                                    let Some(session) = value.get("session") else { outcome=(502,"realtime_invalid_session"); break; };
                                    let Ok(update) = audio.initial(session) else { outcome=(502,"realtime_invalid_session"); break; };
                                    audio_ack_deadline = Some(Instant::now() + WRITE_TIMEOUT);
                                    if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), upstream.send(Message::Text(update.to_string().into()))).await, Ok(Ok(()))) { outcome=(502,"realtime_upstream_error"); break; }
                                    initial_session = Some(value);
                                    continue;
                                }
                                "session.updated" => {
                                    let Some(id) = value.get("event_id").and_then(Value::as_str).filter(|id| valid_realtime_id(id)) else { outcome=(502,"realtime_invalid_session_ack"); break; };
                                    if control_event_ids.len() >= MAX_IDS || !control_event_ids.insert(id.to_owned()) { outcome=(502,"realtime_invalid_session_ack"); break; }
                                    if Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) { outcome=(502,"realtime_control_timeout"); break; }
                                    if value.get("session").is_none_or(|s| audio.ack(s).is_err()) { audio.unexpected_transcription(); outcome=(502,"realtime_invalid_session_ack"); break; }
                                    audio_ack_deadline = None;
                                    if let Some(initial) = initial_session.take() {
                                        let Some(session) = audio.public_session(initial.get("session")) else { outcome=(502,"realtime_invalid_session"); break; };
                                        value = initial;
                                        value["session"] = session;
                                    } else {
                                        let Some(session) = audio.public_session(None) else { outcome=(502,"realtime_invalid_session"); break; };
                                        value["session"] = session;
                                    }
                                }
                                "input_audio_buffer.cleared" => {
                                    let Some(id) = value.get("event_id").and_then(Value::as_str).filter(|id| valid_realtime_id(id)) else { outcome=(502,"realtime_invalid_audio_event"); break; };
                                    if control_event_ids.contains(id) { continue; }
                                    if control_event_ids.len() >= MAX_IDS { outcome=(502,"realtime_invalid_audio_event"); break; }
                                    control_event_ids.insert(id.to_owned());
                                    if audio.clear().is_err() { outcome=(502,"realtime_invalid_audio_event"); break; }
                                    audio_ack_deadline = None;
                                }
                                "input_audio_buffer.speech_started" => {
                                    let Some(id) = value.get("item_id").and_then(Value::as_str) else { outcome=(502,"realtime_invalid_audio_event"); break; };
                                    let Ok(interrupt) = audio.start(id) else { outcome=(502,"realtime_invalid_audio_event"); break; };
                                    if interrupt && event_pending.is_some() && cancel_deadline.is_none() {
                                        cancel_deadline = Some(Instant::now() + WRITE_TIMEOUT);
                                        cancel_unbound = true;
                                    }
                                    if interrupt && let Some((id, _)) = &event_active && cancel_deadline.is_none() {
                                        let cancel = json!({"type":"response.cancel","response_id":id});
                                        cancel_deadline = Some(Instant::now() + WRITE_TIMEOUT);
                                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), upstream.send(Message::Text(cancel.to_string().into()))).await, Ok(Ok(()))) { outcome=(502,"realtime_upstream_error"); break; }
                                    }
                                }
                                "input_audio_buffer.speech_stopped" => {
                                    let Some(id) = value.get("item_id").and_then(Value::as_str) else { outcome=(502,"realtime_invalid_audio_event"); break; };
                                    match audio.stop(id) {
                                        Ok(true) => { vad_deadline.get_or_insert(Instant::now() + WRITE_TIMEOUT); }
                                        Ok(false) => {}
                                        Err(()) => { outcome=(502,"realtime_invalid_audio_event"); break; }
                                    }
                                }
                                "input_audio_buffer.committed" => {
                                    let Some(id) = value.get("item_id").and_then(Value::as_str) else { outcome=(502,"realtime_invalid_audio_event"); break; };
                                    let pending_control = audio.buffer_control_pending();
                                    match audio.commit(id) { Ok(true) if !automatic_waiting => automatic_waiting = true, Ok(false) => {}, _ => { outcome=(502,"realtime_invalid_audio_event"); break; } }
                                    if pending_control && !audio.buffer_control_pending() { audio_ack_deadline = None; }
                                    if !audio.vad_commit_pending() { vad_deadline = None; }
                                }
                                "response.audio.delta" | "response.output_audio.delta" => {
                                    if value.get("delta").is_none_or(|v| audio.output(v).is_err()) { crate::metrics::websocket_lifecycle("audio_rejected"); outcome=(502,"realtime_audio_limit"); break; }
                                }
                                _ => if item_audio(&value, &mut audio, false).is_err() { outcome=(502,"realtime_audio_limit"); break; },
                            }
                        }
                        if !profile.inputs.contains(&Input::Audio) && (kind.contains("audio") || contains_kind(&value,"output_audio")) { outcome=(502,"realtime_unexpected_audio"); break; }
                        let arguments_done = kind == "response.function_call_arguments.done";
                        if !profile.tools && (kind.starts_with("response.function_call_") || contains_kind(&value,"function_call")) {
                            outcome=(502,"realtime_unexpected_tool"); break;
                        }
                        if event_mode {
                            if kind.starts_with("response.") && !matches!(kind, "response.created" | "response.done") {
                                let id = value.get("response_id").and_then(Value::as_str);
                                let required = kind.ends_with(".delta") || kind.starts_with("response.output_") || kind.starts_with("response.function_call_") || kind.starts_with("response.audio_") || kind.starts_with("response.text.");
                                if (required || value.get("response_id").is_some()) && id.is_none_or(|id| event_active.as_ref().is_none_or(|(active, _)| active != id)) {
                                    outcome=(502,"realtime_unexpected_response"); break;
                                }
                            }
                            match kind {
                                "response.created" => {
                                    let Some(id) = value.pointer("/response/id").and_then(Value::as_str).filter(|v| valid_realtime_id(v)) else { outcome=(502,"realtime_invalid_event"); break; };
                                    let Some(permit) = event_pending.take() else { outcome=(502,"realtime_unexpected_response"); break; };
                                    if event_active.is_some() { outcome=(502,"realtime_unexpected_response"); break; }
                                    event_active = Some((id.to_owned(), permit));
                                    if cancel_unbound {
                                        let cancel = json!({"type":"response.cancel","response_id":id});
                                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), upstream.send(Message::Text(cancel.to_string().into()))).await, Ok(Ok(()))) { outcome=(502,"realtime_upstream_error"); break; }
                                        cancel_unbound = false;
                                    }
                                }
                                "response.done" => {
                                    if Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) { outcome=(502,"realtime_control_timeout"); break; }
                                    let Some(id) = value.pointer("/response/id").and_then(Value::as_str) else { outcome=(502,"realtime_invalid_event"); break; };
                                    if !matches!(value.pointer("/response/status").and_then(Value::as_str), Some("completed" | "cancelled" | "failed" | "incomplete")) { outcome=(502,"realtime_invalid_terminal"); break; }
                                    if event_active.as_ref().is_none_or(|(active, _)| active != id) { outcome=(502,"realtime_unexpected_response"); break; }
                                    let (_, mut permit) = event_active.take().expect("matched response");
                                    if let Some(usage) = value.pointer("/response/usage").and_then(crate::audit::validated_websocket_usage) { permit.settle(Some(usage.input), Some(usage.output)); }
                                    cancel_deadline = None;
                                }
                                "error" if event_pending.is_some() || event_active.is_some() => { outcome=(502,"realtime_upstream_error"); break; }
                                _ => {}
                            }
                        }
                        if usage.event(&value, event_mode).is_err() { usage.valid = false; outcome=(502,"realtime_invalid_usage"); break; }
                        let dispatched_call = if arguments_done {
                            value.get("call_id").and_then(Value::as_str)
                        } else {
                            value.get("item")
                                .filter(|item| item.get("type").and_then(Value::as_str) == Some("function_call"))
                                .and_then(|item| item.get("call_id")).and_then(Value::as_str)
                        };
                        if let Some(id) = dispatched_call {
                            if event_mode && !valid_realtime_id(id) { outcome=(502,"realtime_invalid_event"); break; }
                            let key = id_key(id);
                            if calls.len() >= MAX_IDS && !calls.contains(&key) { outcome=(502,"realtime_limit"); break; }
                            calls.insert(key);
                        }
                        let (model_path, id_path) = match kind {
                            "session.created" | "session.updated" => (Some("/session/model"), None),
                            "response.created" | "response.done" => (Some("/response/model"), Some("/response/id")),
                            "conversation.item.created" | "conversation.item.added" | "conversation.item.done"
                            | "response.output_item.added" | "response.output_item.done" => (None, Some("/item/id")),
                            _ => (None, None),
                        };
                        if let Some(id) = id_path.and_then(|path| value.pointer(path)).and_then(Value::as_str) {
                            let key = id_key(id);
                            if owned.len() >= MAX_IDS && !owned.contains(&key) { outcome=(502,"realtime_limit"); break; }
                            owned.insert(key);
                        }
                        if let Some(model) = model_path.and_then(|path| value.pointer_mut(path)) {
                            *model=json!(alias);
                        }
                        if value.get("error").is_some()
                            || value.pointer("/response/status_details/error").is_some()
                        {
                            let safe = json!({"type":"server_error","code":"upstream_realtime_error","message":"upstream realtime error"});
                            if let Some(error) = value.get_mut("error") { *error = safe.clone(); }
                            if let Some(error) = value.pointer_mut("/response/status_details/error") { *error = safe; }
                        }
                        audit.first_byte();
                        ClientMessage::Text(value.to_string().into())
                    }
                    Message::Binary(data) if profile.binary_audio && data.len() <= MAX_FRAME_BYTES => {
                        audit.first_byte();
                        ClientMessage::Binary(data)
                    }
                    Message::Close(_) => break,
                    Message::Ping(v) => ClientMessage::Ping(v),
                    Message::Pong(v) => ClientMessage::Pong(v),
                    _ => { outcome=(502,"realtime_upstream_error"); break; }
                };
                if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(send)).await, Ok(Ok(()))) { outcome=(499,"realtime_client_closed"); break; }
                if audio_mode && audio.ready() && automatic_waiting && event_pending.is_none() {
                    if event_active.is_some() {
                        if cancel_deadline.is_none() {
                            let error = crate::gateway::EventRejection::busy("realtime_response_in_progress").frame(&audit, &candidate);
                            if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                            automatic_waiting = false;
                        }
                    } else {
                        automatic_waiting = false;
                        if !audio.ready() || !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), dispatch.allows(&audit.caller)).await, Ok(true)) || Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) || !gateway.model_allowed(&audit.caller, &alias) || !gateway.routing.dispatchable(&candidate) { outcome=(503,"realtime_dispatch_unavailable"); break; }
                        match deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), crate::gateway::admit_websocket_event(gateway, &audit, &candidate)).await {
                            Ok(Ok(permit)) => event_pending = Some(permit),
                            Ok(Err(rejection)) => {
                                let error = rejection.frame(&audit, &candidate);
                                if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                                continue;
                            }
                            Err(()) => { outcome=(503,"realtime_admission_timeout"); break; }
                        }
                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), dispatch.allows(&audit.caller)).await, Ok(true)) || Instant::now() >= phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline) || !gateway.model_allowed(&audit.caller, &alias) || !gateway.routing.dispatchable(&candidate) { drop(event_pending.take()); outcome=(503,"realtime_dispatch_unavailable"); break; }
                        usage.pending += 1;
                        crate::metrics::websocket_lifecycle("auto_send_attempted");
                        if !matches!(deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), upstream.send(Message::Text(json!({"type":"response.create"}).to_string().into()))).await, Ok(Ok(()))) { outcome=(502,"realtime_upstream_error"); break; }
                    }
                }
            }
        }
    }
    if cancel_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        outcome = (502, "realtime_cancel_timeout");
    } else if audio_ack_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        outcome = (502, "realtime_session_ack_timeout");
    } else if vad_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        outcome = (502, "realtime_vad_commit_timeout");
    }
    if audio_mode {
        if audio.transcription() {
            audit.mark_financial_usage_unknown("auxiliary_transcription_unmetered");
        }
        crate::metrics::websocket_lifecycle(match outcome.1 {
            "realtime_audio_limit" => "audio_limit_closed",
            "realtime_session_ack_timeout" | "realtime_invalid_session_ack" => "audio_ack_closed",
            "realtime_vad_commit_timeout" => "audio_vad_closed",
            "realtime_cancel_timeout" => "audio_cancel_closed",
            _ => "audio_connection_closed",
        });
    }
    usage.apply(&mut audit);
    let close_timeout = Duration::from_millis(500);
    let _ = tokio::join!(
        timeout(close_timeout, upstream.close(None)),
        timeout(close_timeout, client.close())
    );
    drop(upstream);
    drop(client);
    drop(event_pending);
    drop(event_active);
    drop(audit.scheduler_guard.take());
    if audit.finish_durable(outcome.0, outcome.1).await.is_err() {
        tracing::error!(event="usage_commit_unavailable", request_id=%audit.id, protocol="realtime");
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn expired_or_delayed_admission_cannot_reach_dispatch() {
        let sent = AtomicBool::new(false);
        let end = Instant::now() + Duration::from_millis(15);
        let permission = deadline_wait(end, async {
            tokio::time::sleep(Duration::from_millis(40)).await;
            true
        })
        .await;
        if matches!(permission, Ok(true)) {
            let _ = deadline_wait(end, async {
                sent.store(true, Ordering::SeqCst);
            })
            .await;
        }
        assert!(permission.is_err());
        assert!(!sent.load(Ordering::SeqCst));
        assert!(
            deadline_wait(Instant::now(), async {
                sent.store(true, Ordering::SeqCst);
            })
            .await
            .is_err()
        );
        assert!(!sent.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn cancel_and_ack_deadlines_bound_an_in_progress_write() {
        let start = Instant::now();
        let session_end = start + Duration::from_secs(1);
        let cancel = start + Duration::from_millis(30);
        let ack = start + Duration::from_millis(50);
        let deadline = phase_deadline(session_end, Some(cancel), Some(ack), None);
        assert_eq!(deadline, cancel);
        let vad = start + Duration::from_millis(20);
        assert_eq!(
            phase_deadline(session_end, Some(cancel), Some(ack), Some(vad)),
            vad
        );
        let result = deadline_wait(deadline, async {
            tokio::time::sleep(Duration::from_millis(100)).await;
        })
        .await;
        assert!(result.is_err());
    }

    #[test]
    fn actual_redis_lease_exceeds_session_and_cleanup_window() {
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
        let maximum =
            MAX_SESSION + WRITE_TIMEOUT + Duration::from_secs(6) + Duration::from_millis(500);
        assert!(maximum < Duration::from_millis(ttl_ms));
    }

    #[test]
    fn invalid_terminal_status_and_usage_do_not_erase_known_usage() {
        let mut usage = Usage::new();
        usage.pending = 1;
        usage
            .event(
                &json!({"type":"response.created","response":{"id":"one"}}),
                true,
            )
            .unwrap();
        usage.event(&json!({"type":"response.done","response":{"id":"one","status":"completed","usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}), true).unwrap();
        usage.pending = 1;
        usage
            .event(
                &json!({"type":"response.created","response":{"id":"two"}}),
                true,
            )
            .unwrap();
        usage.event(&json!({"type":"response.done","response":{"id":"two","status":"completed","usage":{"input_tokens":0,"output_tokens":0,"total_tokens":5}}}), true).unwrap();
        assert_eq!(
            (usage.known, usage.prompt, usage.completion, usage.total),
            (1, 2, 3, 5)
        );
        assert!(!usage.valid);
        usage.pending = 1;
        usage
            .event(
                &json!({"type":"response.created","response":{"id":"three"}}),
                true,
            )
            .unwrap();
        assert!(usage.event(&json!({"type":"response.done","response":{"id":"three","status":"in_progress","usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}), true).is_err());
        assert!(usage.open.contains(&id_key("three")));
    }

    #[test]
    fn native_long_ids_are_hashed_and_nonterminal_status_is_unknown() {
        let mut usage = Usage::new();
        let raw = format!("{}\u{1}", "opaque".repeat(1000));
        usage
            .event(
                &json!({"type":"response.created","response":{"id":raw.clone()}}),
                false,
            )
            .unwrap();
        assert!(usage.open.contains(&id_key(&raw)));
        usage.event(&json!({"type":"response.done","response":{"id":raw.clone(),"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}), false).unwrap();
        assert!(!usage.valid);
        assert!(usage.ids.contains(&id_key(&raw)));
        assert_eq!(std::mem::size_of::<IdKey>(), 32);
    }
}
