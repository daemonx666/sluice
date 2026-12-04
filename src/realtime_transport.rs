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
fn contains_foreign_reference(value: &Value, owned: &HashSet<String>) -> bool {
    match value {
        Value::Object(map) => map.iter().any(|(key, value)| match key.as_str() {
            "item_id" | "previous_item_id" | "response_id" => {
                !value.is_null() && !value.as_str().is_some_and(|id| owned.contains(id))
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
fn item(value: &Value, profile: &Profile, calls: &HashSet<String>) -> bool {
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
                    .is_some_and(|id| calls.contains(id))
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
    calls: &HashSet<String>,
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
    calls: &HashSet<String>,
    owned: &HashSet<String>,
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
    seen: bool,
    valid: bool,
    cache_valid: bool,
    ids: HashSet<String>,
    open: HashSet<String>,
    pending: usize,
}
impl Usage {
    fn new() -> Self {
        Self {
            valid: true,
            cache_valid: true,
            ..Self::default()
        }
    }
    fn event(&mut self, value: &Value) -> Result<(), ()> {
        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "response.created" {
            let id = value
                .pointer("/response/id")
                .and_then(Value::as_str)
                .ok_or(())?;
            if self.open.len() + self.ids.len() >= MAX_IDS
                || self.ids.contains(id)
                || !self.open.insert(id.to_owned())
            {
                return Err(());
            }
            self.pending = self.pending.saturating_sub(1);
        }
        if kind != "response.done" {
            return Ok(());
        }
        let response = value.get("response").ok_or(())?;
        let id = response.get("id").and_then(Value::as_str).ok_or(())?;
        if !self.open.remove(id) || !self.ids.insert(id.to_owned()) {
            return Err(());
        }
        self.seen = true;
        let usage = response.get("usage");
        let values = usage.and_then(|v| {
            Some((
                v.get("input_tokens")?.as_u64()?,
                v.get("output_tokens")?.as_u64()?,
                v.get("total_tokens")?.as_u64()?,
            ))
        });
        if let Some((prompt, completion, total)) = values {
            let sums = self
                .prompt
                .checked_add(prompt)
                .zip(self.completion.checked_add(completion))
                .zip(self.total.checked_add(total));
            if let Some(((p, c), t)) = sums {
                self.prompt = p;
                self.completion = c;
                self.total = t;
            } else {
                self.valid = false;
            }
        } else {
            self.valid = false;
        }
        if let Some(cached) = usage
            .and_then(|v| {
                v.pointer("/input_token_details/cached_tokens")
                    .or_else(|| v.pointer("/input_tokens_details/cached_tokens"))
            })
            .and_then(Value::as_u64)
        {
            if let Some(sum) = self.cached.checked_add(cached) {
                self.cached = sum;
            } else {
                self.cache_valid = false;
            }
        } else {
            self.cache_valid = false;
        }
        Ok(())
    }
    fn apply(&self, audit: &mut Audit) {
        if self.seen && self.valid && self.open.is_empty() && self.pending == 0 {
            let mut value = json!({"prompt_tokens":self.prompt,"completion_tokens":self.completion,"total_tokens":self.total});
            if self.cache_valid {
                value["cached_input_tokens"] = json!(self.cached);
            }
            audit.usage(&value);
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
        profile.inputs.remove(&Input::Audio);
        profile.binary_audio = false;
    }
    let mut event_pending: Option<crate::gateway::EventAdmission> = None;
    let mut event_active: Option<(String, crate::gateway::EventAdmission)> = None;
    let mut cancel_deadline: Option<Instant> = None;
    let mut calls = HashSet::<String>::new();
    let mut owned = HashSet::<String>::new();
    let mut usage = Usage::new();
    let end = Instant::now() + MAX_SESSION;
    let mut outcome = (200, "realtime_closed");
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(end) => { outcome=(200,"realtime_timeout"); break; }
            _ = async { if let Some(deadline) = cancel_deadline { tokio::time::sleep_until(deadline).await } }, if cancel_deadline.is_some() => { outcome=(502,"realtime_cancel_timeout"); break; }
            incoming = client.next() => {
                let Some(Ok(message)) = incoming else { break; };
                let send = match message {
                    ClientMessage::Text(text) => {
                        if !dispatch.allows(&audit.caller).await { outcome=(401,"invalid_api_key"); break; }
                        if text.len() > MAX_FRAME_BYTES { outcome=(400,"realtime_invalid_event"); break; }
                        let Ok(mut value) = serde_json::from_str::<Value>(&text) else { outcome=(400,"realtime_invalid_event"); break; };
                        if !client_event(&mut value,&profile,&alias,&upstream_model,&calls,&owned) { outcome=(400,"realtime_invalid_event"); break; }
                        if let Some(policy) = &policy
                            && let Err((status, reason)) = policy.apply_frame(Protocol::Realtime, &mut value, &audit)
                        {
                            outcome = (status, reason);
                            let message = frame_error(status, reason, &audit.id);
                            let _ = timeout(WRITE_TIMEOUT, client.send(ClientMessage::Text(message.into()))).await;
                            break;
                        }
                        let kind = value.get("type").and_then(Value::as_str);
                        if kind == Some("response.create") && !gateway.model_allowed(&audit.caller, &alias) { outcome=(404,"model_not_found"); break; }
                        if event_mode && kind == Some("response.create") {
                            if event_pending.is_some() || event_active.is_some() {
                                let error = crate::gateway::EventRejection::busy("realtime_response_in_progress").frame(&audit, &candidate);
                                if !matches!(timeout(WRITE_TIMEOUT, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                                continue;
                            }
                            match crate::gateway::admit_websocket_event(gateway, &audit, &candidate).await {
                                Ok(permit) => event_pending = Some(permit),
                                Err(rejection) => {
                                    let error = rejection.frame(&audit, &candidate);
                                    if !matches!(timeout(WRITE_TIMEOUT, client.send(ClientMessage::Text(error.into()))).await, Ok(Ok(()))) { break; }
                                    continue;
                                }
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
                            if !gateway.model_allowed(&audit.caller, &alias) { drop(event_pending.take()); outcome=(404,"model_not_found"); break; }
                            if usage.pending >= MAX_IDS { outcome=(400,"realtime_limit"); break; }
                            usage.pending += 1;
                        }
                        Message::Text(value.to_string().into())
                    }
                    ClientMessage::Close(_) => break,
                    ClientMessage::Ping(v) => Message::Ping(v),
                    ClientMessage::Pong(v) => Message::Pong(v),
                    ClientMessage::Binary(data) if profile.binary_audio && data.len() <= MAX_FRAME_BYTES => {
                        if !dispatch.allows(&audit.caller).await { outcome=(401,"invalid_api_key"); break; }
                        Message::Binary(data)
                    }
                    ClientMessage::Binary(_) => { outcome=(400,"realtime_invalid_event"); break; }
                };
                if !matches!(timeout(WRITE_TIMEOUT, upstream.send(send)).await, Ok(Ok(()))) { outcome=(502,"realtime_upstream_error"); break; }
            }
            incoming = upstream.next() => {
                let message = match incoming { Some(Ok(message)) => message, Some(Err(_)) => {outcome=(502,"realtime_upstream_error"); break;}, None => {outcome=(502,"realtime_upstream_closed"); break;} };
                let send = match message {
                    Message::Text(text) => {
                        if text.len() > MAX_FRAME_BYTES { outcome=(502,"realtime_upstream_error"); break; }
                        let Ok(mut value) = serde_json::from_str::<Value>(&text) else { outcome=(502,"realtime_upstream_error"); break; };
                        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
                        if !profile.inputs.contains(&Input::Audio) && (kind.contains("audio") || contains_kind(&value,"output_audio")) { outcome=(502,"realtime_unexpected_audio"); break; }
                        let arguments_done = kind == "response.function_call_arguments.done";
                        if !profile.tools && (kind.starts_with("response.function_call_") || contains_kind(&value,"function_call")) {
                            outcome=(502,"realtime_unexpected_tool"); break;
                        }
                        if event_mode {
                            match kind {
                                "response.created" => {
                                    let Some(id) = value.pointer("/response/id").and_then(Value::as_str).filter(|v| !v.is_empty()) else { outcome=(502,"realtime_invalid_event"); break; };
                                    let Some(permit) = event_pending.take() else { outcome=(502,"realtime_unexpected_response"); break; };
                                    if event_active.is_some() { outcome=(502,"realtime_unexpected_response"); break; }
                                    event_active = Some((id.to_owned(), permit));
                                }
                                "response.done" => {
                                    let Some(id) = value.pointer("/response/id").and_then(Value::as_str) else { outcome=(502,"realtime_invalid_event"); break; };
                                    if event_active.as_ref().is_none_or(|(active, _)| active != id) { outcome=(502,"realtime_unexpected_response"); break; }
                                    let (_, mut permit) = event_active.take().expect("matched response");
                                    let usage = value.pointer("/response/usage");
                                    let valid = usage.is_some_and(|v| v.get("total_tokens").and_then(Value::as_u64).is_some());
                                    if valid { permit.settle(usage.and_then(|v| v.get("input_tokens")).and_then(Value::as_u64), usage.and_then(|v| v.get("output_tokens")).and_then(Value::as_u64)); }
                                    cancel_deadline = None;
                                }
                                "error" if event_pending.is_some() || event_active.is_some() => { outcome=(502,"realtime_upstream_error"); break; }
                                _ => {}
                            }
                        }
                        if usage.event(&value).is_err() { outcome=(502,"realtime_invalid_usage"); break; }
                        let dispatched_call = if arguments_done {
                            value.get("call_id").and_then(Value::as_str)
                        } else {
                            value.get("item")
                                .filter(|item| item.get("type").and_then(Value::as_str) == Some("function_call"))
                                .and_then(|item| item.get("call_id")).and_then(Value::as_str)
                        };
                        if let Some(id) = dispatched_call
                            && !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
                        {
                            if calls.len() >= MAX_IDS && !calls.contains(id) { outcome=(502,"realtime_limit"); break; }
                            calls.insert(id.to_owned());
                        }
                        let (model_path, id_path) = match kind {
                            "session.created" | "session.updated" => (Some("/session/model"), None),
                            "response.created" | "response.done" => (Some("/response/model"), Some("/response/id")),
                            "conversation.item.created" | "conversation.item.added" | "conversation.item.done"
                            | "response.output_item.added" | "response.output_item.done" => (None, Some("/item/id")),
                            _ => (None, None),
                        };
                        if let Some(id) = id_path.and_then(|path| value.pointer(path)).and_then(Value::as_str) {
                            if owned.len() >= MAX_IDS && !owned.contains(id) { outcome=(502,"realtime_limit"); break; }
                            owned.insert(id.to_owned());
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
                if !matches!(timeout(WRITE_TIMEOUT, client.send(send)).await, Ok(Ok(()))) { outcome=(499,"realtime_client_closed"); break; }
            }
        }
    }
    usage.apply(&mut audit);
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
