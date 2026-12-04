use super::{
    ir::{Event, Finish, object_arguments},
    stream_to_chat, stream_to_responses,
};
use crate::protocol::Operation;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_STATE: usize = 1024 * 1024;
const MAX_TOOLS: usize = 128;

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    arguments: String,
    closed: bool,
}

pub(super) struct PublicStream {
    source: Operation,
    destination: Operation,
    alias: String,
    id: String,
    created: u64,
    source_id: Option<String>,
    response_decoder: Option<stream_to_chat::ToChat>,
    response_encoder: Option<stream_to_responses::ToResponses>,
    calls: BTreeMap<usize, Call>,
    blocks: BTreeMap<usize, bool>,
    next_block: usize,
    ids: HashSet<String>,
    finish: Option<Finish>,
    usage: Value,
    size: usize,
    started: bool,
    output_text_open: bool,
    output_index: usize,
    pending_call: Option<(usize, String, String)>,
    input_stopped: bool,
    request: Value,
    gemini_terminal_usage: Option<Value>,
    gemini_unidentified: bool,
    claude_usage: Map<String, Value>,
    chat_terminal_usage: Option<Value>,
    completed_terminal_usage: Option<Value>,
}

impl PublicStream {
    pub(super) fn new(
        source: Operation,
        destination: Operation,
        alias: String,
        request: Value,
    ) -> Self {
        Self {
            source,
            destination,
            alias: alias.clone(),
            id: format!("sluice_{}", uuid::Uuid::new_v4().simple()),
            created: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |v| v.as_secs()),
            source_id: None,
            response_decoder: (source == Operation::Responses)
                .then(|| stream_to_chat::ToChat::new(alias.clone(), false)),
            response_encoder: (destination == Operation::Responses)
                .then(|| stream_to_responses::ToResponses::new(alias)),
            calls: BTreeMap::new(),
            blocks: BTreeMap::new(),
            next_block: 0,
            ids: HashSet::new(),
            finish: None,
            usage: json!({}),
            size: 0,
            started: false,
            output_text_open: false,
            output_index: 0,
            pending_call: None,
            input_stopped: false,
            request,
            gemini_terminal_usage: None,
            gemini_unidentified: false,
            claude_usage: Map::new(),
            chat_terminal_usage: None,
            completed_terminal_usage: None,
        }
    }

    fn add(&mut self, amount: usize) -> Result<(), ()> {
        self.size = self.size.checked_add(amount).ok_or(())?;
        (self.size <= MAX_STATE).then_some(()).ok_or(())
    }

    fn usage(&mut self, value: &Value) -> Result<(), ()> {
        if self.source == Operation::Messages {
            let mut next = self.claude_usage.clone();
            let source = match value.get("type").and_then(Value::as_str) {
                Some("message_start") => value.pointer("/message/usage"),
                Some("message_delta") => value.get("usage"),
                _ => None,
            };
            if let Some(source) = source {
                let source = source.as_object().ok_or(())?;
                for key in [
                    "input_tokens",
                    "output_tokens",
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                ] {
                    if let Some(value) = source.get(key) {
                        value.as_u64().filter(|n| *n <= i64::MAX as u64).ok_or(())?;
                        next.insert(key.into(), value.clone());
                    }
                }
            }
            let merged = json!({"usage":next});
            if let Some(usage) = self
                .source
                .usage(&merged)
                .and_then(|v| v.as_object().cloned())
            {
                if usage
                    .values()
                    .any(|v| v.as_u64().is_none_or(|n| n > i64::MAX as u64))
                {
                    return Err(());
                }
                if let (Some(input), Some(output)) = (
                    usage.get("prompt_tokens").and_then(Value::as_u64),
                    usage.get("completion_tokens").and_then(Value::as_u64),
                ) && input
                    .checked_add(output)
                    .is_none_or(|total| total > i64::MAX as u64)
                {
                    return Err(());
                }
                if let Some(current) = self.usage.as_object_mut() {
                    current.extend(usage);
                }
            }
            self.claude_usage = next;
            return Ok(());
        }
        if let Some(usage) = self
            .source
            .usage(value)
            .and_then(|v| v.as_object().cloned())
        {
            if usage.values().any(Value::is_null) {
                return Err(());
            }
            if let Some(current) = self.usage.as_object_mut() {
                current.extend(usage);
            }
        }
        Ok(())
    }

    fn chat_chunk(&mut self, value: &Value) -> Result<Vec<Event>, ()> {
        let root = value.as_object().ok_or(())?;
        if root.keys().any(|key| {
            !matches!(
                key.as_str(),
                "id" | "object"
                    | "created"
                    | "model"
                    | "choices"
                    | "usage"
                    | "system_fingerprint"
                    | "service_tier"
            )
        }) || ["system_fingerprint", "service_tier"]
            .iter()
            .any(|key| value.get(key).is_some_and(|v| !v.is_null()))
        {
            return Err(());
        }
        let id = value
            .get("id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .ok_or(())?;
        if self
            .source_id
            .as_deref()
            .is_some_and(|existing| existing != id)
        {
            return Err(());
        }
        if self.source_id.is_none() {
            self.add(id.len())?;
            self.source_id = Some(id.to_owned());
        }
        let choices = value.get("choices").and_then(Value::as_array).ok_or(())?;
        if choices.is_empty() {
            return Ok(vec![]);
        }
        if choices.len() != 1 || self.finish.is_some() {
            return Err(());
        }
        let choice = &choices[0];
        if choice.as_object().is_none_or(|v| {
            v.keys()
                .any(|k| !matches!(k.as_str(), "index" | "delta" | "finish_reason" | "logprobs"))
        }) || choice.get("index").and_then(Value::as_u64) != Some(0)
            || choice.get("logprobs").is_some_and(|v| !v.is_null())
        {
            return Err(());
        }
        let delta = choice.get("delta").and_then(Value::as_object).ok_or(())?;
        if delta
            .keys()
            .any(|key| !matches!(key.as_str(), "role" | "content" | "tool_calls"))
            || delta
                .get("role")
                .is_some_and(|v| !v.is_null() && v != "assistant")
        {
            return Err(());
        }
        let mut events = Vec::new();
        if let Some(text) = delta.get("content").filter(|v| !v.is_null()) {
            if !self.calls.is_empty() {
                return Err(());
            }
            let text = text.as_str().ok_or(())?;
            self.add(text.len())?;
            events.push(Event::Text(text.to_owned()));
        }
        if let Some(calls) = delta.get("tool_calls").filter(|v| !v.is_null()) {
            for call in calls.as_array().ok_or(())? {
                let object = call.as_object().ok_or(())?;
                if object
                    .keys()
                    .any(|k| !matches!(k.as_str(), "index" | "id" | "type" | "function"))
                    || call
                        .get("type")
                        .is_some_and(|v| !v.is_null() && v != "function")
                {
                    return Err(());
                }
                let index = call
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(())?;
                if index >= MAX_TOOLS {
                    return Err(());
                }
                let id = call
                    .get("id")
                    .filter(|v| !v.is_null())
                    .map(|v| v.as_str().ok_or(()))
                    .transpose()?;
                let function = call
                    .get("function")
                    .filter(|v| !v.is_null())
                    .map(|v| v.as_object().ok_or(()))
                    .transpose()?;
                if function.is_some_and(|v| {
                    v.keys()
                        .any(|k| !matches!(k.as_str(), "name" | "arguments"))
                }) {
                    return Err(());
                }
                let name = function
                    .and_then(|v| v.get("name"))
                    .filter(|v| !v.is_null())
                    .map(|v| v.as_str().ok_or(()))
                    .transpose()?;
                let args = function
                    .and_then(|v| v.get("arguments"))
                    .filter(|v| !v.is_null())
                    .map(|v| v.as_str().ok_or(()))
                    .transpose()?;
                self.add(
                    id.map_or(0, str::len) + name.map_or(0, str::len) + args.map_or(0, str::len),
                )?;
                let state = self.calls.entry(index).or_default();
                if let Some(id) = id {
                    if !state.id.is_empty() && state.id != id {
                        return Err(());
                    }
                    state.id = id.into();
                }
                if let Some(name) = name {
                    state.name.push_str(name);
                }
                if let Some(args) = args {
                    state.arguments.push_str(args);
                }
            }
        }
        if let Some(finish) = choice.get("finish_reason").filter(|v| !v.is_null()) {
            self.finish = Some(match finish.as_str() {
                Some("stop") => Finish::Stop,
                Some("length") => Finish::Length,
                Some("tool_calls") => Finish::ToolCalls,
                Some("content_filter") => Finish::Safety,
                _ => return Err(()),
            });
        }
        Ok(events)
    }

    fn input(&mut self, value: Option<&Value>) -> Result<Vec<Event>, ()> {
        if self.input_stopped {
            return Err(());
        }
        let Some(value) = value else {
            return self.finish_input();
        };
        if self.source == Operation::Chat
            && value
                .pointer("/usage/completion_tokens_details/reasoning_tokens")
                .and_then(Value::as_u64)
                .is_some_and(|n| n > 0)
            || self.source == Operation::GeminiStream
                && value
                    .pointer("/usageMetadata/thoughtsTokenCount")
                    .and_then(Value::as_u64)
                    .is_some_and(|n| n > 0)
            || self.source == Operation::Messages
                && match value.get("type").and_then(Value::as_str) {
                    Some("message_start") => value
                        .pointer("/message/usage/server_tool_use")
                        .is_some_and(|v| !v.is_null()),
                    Some("message_delta") => value
                        .pointer("/usage/server_tool_use")
                        .is_some_and(|v| !v.is_null()),
                    _ => false,
                }
        {
            return Err(());
        }
        if self.source != Operation::Messages {
            self.usage(value)?;
        }
        match self.source {
            Operation::Chat => {
                let events = self.chat_chunk(value)?;
                if self.finish.is_some() {
                    self.chat_terminal_usage = self.source.usage(value);
                }
                Ok(events)
            }
            Operation::Responses => {
                let chunks = self.response_decoder.as_mut().ok_or(())?.feed(value)?;
                let mut events = Vec::new();
                for chunk in chunks {
                    events.extend(self.chat_chunk(&chunk)?);
                }
                if matches!(
                    value.get("type").and_then(Value::as_str),
                    Some("response.completed" | "response.incomplete")
                ) {
                    events.extend(self.finish_input()?);
                }
                Ok(events)
            }
            Operation::Messages => {
                let events = self.claude(value)?;
                self.usage(value)?;
                Ok(events)
            }
            Operation::GeminiStream => self.gemini(value),
            _ => Err(()),
        }
    }

    fn claude(&mut self, value: &Value) -> Result<Vec<Event>, ()> {
        match value.get("type").and_then(Value::as_str).ok_or(())? {
            "message_start" => {
                if self.source_id.is_some()
                    || value.pointer("/message/role") != Some(&json!("assistant"))
                    || value.pointer("/message/type") != Some(&json!("message"))
                    || value
                        .pointer("/message/content")
                        .and_then(Value::as_array)
                        .is_none_or(|parts| !parts.is_empty())
                    || value
                        .get("message")
                        .and_then(Value::as_object)
                        .is_none_or(|v| {
                            v.keys().any(|k| {
                                !matches!(
                                    k.as_str(),
                                    "id" | "type"
                                        | "role"
                                        | "content"
                                        | "model"
                                        | "stop_reason"
                                        | "stop_sequence"
                                        | "usage"
                                )
                            })
                        })
                {
                    return Err(());
                }
                let id = value
                    .pointer("/message/id")
                    .and_then(Value::as_str)
                    .filter(|v| !v.is_empty())
                    .ok_or(())?;
                self.add(id.len())?;
                self.source_id = Some(id.into());
                Ok(vec![])
            }
            "content_block_start" => {
                if self.source_id.is_none() || self.finish.is_some() {
                    return Err(());
                }
                let index = value
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .filter(|v| *v < MAX_TOOLS)
                    .ok_or(())?;
                if index != self.next_block || !self.blocks.is_empty() {
                    return Err(());
                }
                self.next_block += 1;
                let block = value.get("content_block").ok_or(())?;
                match block.get("type").and_then(Value::as_str) {
                    Some("text")
                        if block.as_object().is_some_and(|v| {
                            v.keys().all(|k| matches!(k.as_str(), "type" | "text"))
                        }) && block.get("text").and_then(Value::as_str) == Some("")
                            && self.calls.is_empty() =>
                    {
                        self.blocks.insert(index, false);
                        Ok(vec![])
                    }
                    Some("tool_use") => {
                        if block.as_object().is_none_or(|v| {
                            v.keys()
                                .any(|k| !matches!(k.as_str(), "type" | "id" | "name" | "input"))
                        }) {
                            return Err(());
                        }
                        let id = block
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|v| !v.is_empty())
                            .ok_or(())?;
                        let name = block
                            .get("name")
                            .and_then(Value::as_str)
                            .filter(|v| !v.is_empty())
                            .ok_or(())?;
                        if block.get("input") != Some(&json!({})) || self.calls.contains_key(&index)
                        {
                            return Err(());
                        }
                        self.add(id.len() + name.len())?;
                        self.calls.insert(
                            index,
                            Call {
                                id: id.into(),
                                name: name.into(),
                                ..Default::default()
                            },
                        );
                        self.blocks.insert(index, true);
                        Ok(vec![])
                    }
                    _ => Err(()),
                }
            }
            "content_block_delta" => {
                let index = value
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(())?;
                let delta = value.get("delta").ok_or(())?;
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta")
                        if self.calls.is_empty()
                            && self.blocks.get(&index) == Some(&false)
                            && delta.as_object().is_some_and(|v| {
                                v.keys().all(|k| matches!(k.as_str(), "type" | "text"))
                            }) =>
                    {
                        let text = delta.get("text").and_then(Value::as_str).ok_or(())?;
                        self.add(text.len())?;
                        Ok(vec![Event::Text(text.into())])
                    }
                    Some("input_json_delta")
                        if self.blocks.get(&index) == Some(&true)
                            && delta.as_object().is_some_and(|v| {
                                v.keys()
                                    .all(|k| matches!(k.as_str(), "type" | "partial_json"))
                            }) =>
                    {
                        let part = delta
                            .get("partial_json")
                            .and_then(Value::as_str)
                            .ok_or(())?;
                        self.add(part.len())?;
                        let call = self
                            .calls
                            .get_mut(&index)
                            .filter(|call| !call.closed)
                            .ok_or(())?;
                        call.arguments.push_str(part);
                        Ok(vec![])
                    }
                    _ => Err(()),
                }
            }
            "content_block_stop" => {
                let index = value
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(())?;
                if self.blocks.remove(&index).is_none() {
                    return Err(());
                }
                if let Some(call) = self.calls.get_mut(&index) {
                    if call.closed {
                        return Err(());
                    }
                    if call.arguments.is_empty() {
                        call.arguments = "{}".into();
                    }
                    call.closed = true;
                }
                Ok(vec![])
            }
            "message_delta" => {
                if self.source_id.is_none()
                    || self.finish.is_some()
                    || !self.blocks.is_empty()
                    || value
                        .pointer("/usage/output_tokens")
                        .and_then(Value::as_u64)
                        .is_none_or(|n| n > i64::MAX as u64)
                    || value
                        .get("delta")
                        .and_then(Value::as_object)
                        .is_none_or(|v| {
                            v.keys()
                                .any(|k| !matches!(k.as_str(), "stop_reason" | "stop_sequence"))
                        })
                    || value
                        .pointer("/delta/stop_sequence")
                        .is_some_and(|v| !v.is_null())
                {
                    return Err(());
                }
                self.finish = Some(
                    match value.pointer("/delta/stop_reason").and_then(Value::as_str) {
                        Some("end_turn") => Finish::Stop,
                        Some("max_tokens") => Finish::Length,
                        Some("tool_use") => Finish::ToolCalls,
                        Some("refusal") => Finish::Safety,
                        _ => return Err(()),
                    },
                );
                Ok(vec![])
            }
            "message_stop" if self.source_id.is_some() && self.blocks.is_empty() => {
                self.finish_input()
            }
            "ping" => Ok(vec![]),
            _ => Err(()),
        }
    }

    fn gemini(&mut self, value: &Value) -> Result<Vec<Event>, ()> {
        if value.as_object().is_none_or(|v| {
            v.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "candidates"
                        | "usageMetadata"
                        | "modelVersion"
                        | "responseId"
                        | "promptFeedback"
                )
            })
        }) || value
            .get("promptFeedback")
            .is_some_and(|v| !v.is_null() && v.as_object().is_none_or(|v| !v.is_empty()))
        {
            return Err(());
        }
        if let Some(id) = value.get("responseId") {
            let id = id.as_str().filter(|id| !id.is_empty()).ok_or(())?;
            if self
                .source_id
                .as_deref()
                .is_some_and(|previous| previous != id)
            {
                return Err(());
            }
            if self.source_id.is_none() {
                self.add(id.len())?;
                self.source_id = Some(id.to_owned());
            }
        } else {
            self.gemini_unidentified = true;
        }
        if self.finish.is_some() && value.get("candidates").is_some() {
            return Err(());
        }
        let Some(candidates) = value.get("candidates") else {
            if self.finish.is_some() {
                self.gemini_terminal_usage = None;
            }
            return Ok(vec![]);
        };
        let candidate = candidates
            .as_array()
            .filter(|v| v.len() == 1)
            .and_then(|v| v.first())
            .ok_or(())?;
        if candidate.as_object().is_none_or(|v| {
            v.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "index" | "content" | "finishReason" | "safetyRatings"
                )
            })
        }) || candidate
            .get("index")
            .is_some_and(|v| v.as_u64() != Some(0))
            || candidate
                .get("safetyRatings")
                .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|v| !v.is_empty()))
        {
            return Err(());
        }
        let mut events = Vec::new();
        if let Some(content) = candidate.get("content")
            && (content
                .as_object()
                .is_none_or(|v| v.keys().any(|k| !matches!(k.as_str(), "role" | "parts")))
                || content.get("role").is_some_and(|v| v != "model"))
        {
            return Err(());
        }
        if let Some(parts) = candidate.pointer("/content/parts") {
            for part in parts.as_array().ok_or(())? {
                let object = part.as_object().ok_or(())?;
                if object.len() != 1 {
                    return Err(());
                }
                if let Some(text) = part.get("text") {
                    if !self.calls.is_empty() {
                        return Err(());
                    }
                    let text = text.as_str().ok_or(())?;
                    self.add(text.len())?;
                    events.push(Event::Text(text.into()));
                } else if let Some(call) = part.get("functionCall") {
                    let object = call.as_object().ok_or(())?;
                    if object
                        .keys()
                        .any(|v| !matches!(v.as_str(), "id" | "name" | "args"))
                        || self.calls.len() >= MAX_TOOLS
                    {
                        return Err(());
                    }
                    let index = self.calls.len();
                    let id = match call.get("id") {
                        Some(value) => value
                            .as_str()
                            .filter(|v| !v.is_empty())
                            .ok_or(())?
                            .to_owned(),
                        None => format!("call_{}_{}", self.id, index + 1),
                    };
                    let name = call
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|v| !v.is_empty())
                        .ok_or(())?
                        .to_owned();
                    let args = call.get("args").filter(|v| v.is_object()).ok_or(())?;
                    let arguments = serde_json::to_string(args).map_err(|_| ())?;
                    self.add(id.len() + name.len() + arguments.len())?;
                    self.calls.insert(
                        index,
                        Call {
                            id,
                            name,
                            arguments,
                            closed: true,
                        },
                    );
                } else {
                    return Err(());
                }
            }
        }
        if let Some(reason) = candidate.get("finishReason").and_then(Value::as_str) {
            self.finish = Some(match reason {
                "STOP" if self.calls.is_empty() => Finish::Stop,
                "STOP" => Finish::ToolCalls,
                "MAX_TOKENS" => Finish::Length,
                "SAFETY" => Finish::Safety,
                _ => return Err(()),
            });
            self.gemini_terminal_usage = self.source.usage(value);
        }
        Ok(events)
    }

    fn finish_input(&mut self) -> Result<Vec<Event>, ()> {
        let finish = self.finish.ok_or(())?;
        if (finish == Finish::ToolCalls) != !self.calls.is_empty() {
            return Err(());
        }
        let mut events = Vec::new();
        for (number, call) in self.calls.values().enumerate() {
            if call.id.is_empty()
                || call.name.is_empty()
                || !self.ids.insert(call.id.clone())
                || (self.source == Operation::Messages && !call.closed)
            {
                return Err(());
            }
            object_arguments(&call.arguments)?;
            events.push(Event::ToolStart {
                index: number,
                id: call.id.clone(),
                name: call.name.clone(),
            });
            events.push(Event::ToolArguments {
                index: number,
                fragment: call.arguments.clone(),
            });
        }
        self.input_stopped = true;
        events.push(Event::Finish(finish));
        Ok(events)
    }

    fn chunk(&self, delta: Value, finish: Option<&str>) -> Value {
        json!({"id":self.id,"object":"chat.completion.chunk","created":self.created,"model":self.alias,"choices":[{"index":0,"delta":delta,"finish_reason":finish,"logprobs":null}]})
    }

    fn response_events(&mut self, chunk: Option<Value>) -> Result<Vec<Value>, ()> {
        let mut result = self
            .response_encoder
            .as_mut()
            .ok_or(())?
            .feed(chunk.as_ref())?;
        for event in &mut result {
            if let Some(response) = event.get_mut("response") {
                for key in ["tool_choice", "parallel_tool_calls", "tools"] {
                    if let Some(value) = self.request.get(key).filter(|v| !v.is_null()) {
                        response[key] = value.clone();
                    }
                }
            }
        }
        Ok(result)
    }

    fn begin(&mut self) -> Result<Vec<Value>, ()> {
        if self.started {
            return Ok(vec![]);
        }
        self.started = true;
        match self.destination {
            Operation::Chat => Ok(vec![
                self.chunk(json!({"role":"assistant","content":""}), None),
            ]),
            Operation::Responses => {
                self.response_events(Some(self.chunk(json!({"role":"assistant"}), None)))
            }
            Operation::Messages => {
                let input = self
                    .usage
                    .get("prompt_tokens")
                    .and_then(Value::as_u64)
                    .ok_or(())?;
                let output = self
                    .usage
                    .get("completion_tokens")
                    .and_then(Value::as_u64)
                    .ok_or(())?;
                let read = self
                    .usage
                    .get("cached_input_tokens")
                    .and_then(Value::as_u64)
                    .ok_or(())?;
                let write = self
                    .usage
                    .get("cache_write_input_tokens")
                    .and_then(Value::as_u64);
                let uncached = input
                    .checked_sub(read)
                    .and_then(|v| v.checked_sub(write.unwrap_or(0)))
                    .ok_or(())?;
                let mut usage = json!({"input_tokens":uncached,"output_tokens":output});
                usage["cache_read_input_tokens"] = json!(read);
                if let Some(write) = write {
                    usage["cache_creation_input_tokens"] = json!(write);
                }
                Ok(vec![
                    json!({"type":"message_start","message":{"id":self.id,"type":"message","role":"assistant","model":self.alias,"content":[],"stop_reason":null,"stop_sequence":null,"usage":usage}}),
                ])
            }
            Operation::GeminiStream => Ok(vec![]),
            _ => Err(()),
        }
    }

    fn output(&mut self, event: Event) -> Result<Vec<Value>, ()> {
        let mut events = self.begin()?;
        match event {
            Event::Text(text) => match self.destination {
                Operation::Chat => events.push(self.chunk(json!({"content":text}), None)),
                Operation::Responses => { let chunk = self.chunk(json!({"content":text}), None); events.extend(self.response_events(Some(chunk))?); }
                Operation::Messages => {
                    if !self.output_text_open {
                        self.output_text_open = true;
                        events.push(json!({"type":"content_block_start","index":self.output_index,"content_block":{"type":"text","text":""}}));
                    }
                    events.push(json!({"type":"content_block_delta","index":self.output_index,"delta":{"type":"text_delta","text":text}}));
                }
                Operation::GeminiStream => events.push(json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":text}]}}]})),
                _ => return Err(()),
            },
            Event::ToolStart { index, id, name } => {
                if self.pending_call.is_some() { return Err(()); }
                if self.destination == Operation::Messages && self.output_text_open {
                    events.push(json!({"type":"content_block_stop","index":self.output_index}));
                    self.output_index += 1; self.output_text_open = false;
                }
                self.pending_call = Some((index, id, name));
            }
            Event::ToolArguments { index, fragment } => {
                let (expected, id, name) = self.pending_call.take().ok_or(())?;
                if index != expected { return Err(()); }
                let arguments = object_arguments(&fragment)?;
                match self.destination {
                    Operation::Chat => events.push(self.chunk(json!({"tool_calls":[{"index":index,"id":id,"type":"function","function":{"name":name,"arguments":fragment}}]}), None)),
                    Operation::Responses => { let chunk = self.chunk(json!({"tool_calls":[{"index":index,"id":id,"type":"function","function":{"name":name,"arguments":fragment}}]}), None); events.extend(self.response_events(Some(chunk))?); }
                    Operation::Messages => {
                        events.push(json!({"type":"content_block_start","index":self.output_index,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}));
                        events.push(json!({"type":"content_block_delta","index":self.output_index,"delta":{"type":"input_json_delta","partial_json":fragment}}));
                        events.push(json!({"type":"content_block_stop","index":self.output_index})); self.output_index += 1;
                    }
                    Operation::GeminiStream => events.push(json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"functionCall":{"id":id,"name":name,"args":arguments}}]}}]})),
                    _ => return Err(()),
                }
            }
            Event::Finish(finish) => {
                if self.pending_call.is_some() { return Err(()); }
                if self.destination == Operation::Messages && finish == Finish::Stop
                    && self.request.get("stop_sequences").and_then(Value::as_array).is_some_and(|v| !v.is_empty()) { return Err(()); }
                match self.destination {
                    Operation::Chat | Operation::Responses => {
                        let reason = match finish { Finish::Stop => "stop", Finish::Length => "length", Finish::ToolCalls => "tool_calls", Finish::Safety if self.destination == Operation::Chat => "content_filter", Finish::Safety => return Err(()) };
                        let chunk = self.chunk(json!({}), Some(reason));
                        if self.destination == Operation::Chat {
                            events.push(chunk);
                            if self.request.pointer("/stream_options/include_usage").and_then(Value::as_bool) == Some(true) && self.usage.as_object().is_some_and(|v| !v.is_empty()) {
                                let mut usage = json!({});
                                for key in ["prompt_tokens", "completion_tokens", "total_tokens"] { if let Some(v) = self.usage.get(key) { usage[key] = v.clone(); } }
                                if let Some(v) = self.usage.get("cached_input_tokens") { usage["prompt_tokens_details"] = json!({"cached_tokens":v}); }
                                events.push(json!({"id":self.id,"object":"chat.completion.chunk","created":self.created,"model":self.alias,"choices":[],"usage":usage}));
                            }
                        } else {
                            events.extend(self.response_events(Some(chunk))?);
                            let total = self.usage.get("total_tokens").and_then(Value::as_u64).or_else(|| self.usage.get("prompt_tokens").and_then(Value::as_u64)?.checked_add(self.usage.get("completion_tokens").and_then(Value::as_u64)?));
                            if let (Some(input), Some(output), Some(total)) = (self.usage.get("prompt_tokens"), self.usage.get("completion_tokens"), total) {
                                let mut usage = json!({"prompt_tokens":input,"completion_tokens":output,"total_tokens":total});
                                if let Some(cached) = self.usage.get("cached_input_tokens") { usage["prompt_tokens_details"] = json!({"cached_tokens":cached}); }
                                events.extend(self.response_events(Some(json!({"id":self.id,"created":self.created,"choices":[],"usage":usage})))?);
                            }
                            events.extend(self.response_events(None)?);
                        }
                    }
                    Operation::Messages => {
                        if self.output_text_open { events.push(json!({"type":"content_block_stop","index":self.output_index})); self.output_text_open = false; }
                        let reason = match finish { Finish::Stop => "end_turn", Finish::Length => "max_tokens", Finish::ToolCalls => "tool_use", Finish::Safety => return Err(()) };
                        let output = self.usage.get("completion_tokens").and_then(Value::as_u64).ok_or(())?;
                        events.push(json!({"type":"message_delta","delta":{"stop_reason":reason,"stop_sequence":null},"usage":{"output_tokens":output}}));
                        events.push(json!({"type":"message_stop"}));
                    }
                    Operation::GeminiStream => {
                        let reason = match finish { Finish::Stop | Finish::ToolCalls => "STOP", Finish::Length => "MAX_TOKENS", Finish::Safety => "SAFETY" };
                        let mut value = json!({"candidates":[{"index":0,"finishReason":reason}]});
                        let mut usage = json!({});
                        for (from, to) in [("prompt_tokens", "promptTokenCount"), ("completion_tokens", "candidatesTokenCount"), ("total_tokens", "totalTokenCount"), ("cached_input_tokens", "cachedContentTokenCount")] { if let Some(v) = self.usage.get(from) { usage[to] = v.clone(); } }
                        if usage.as_object().is_some_and(|v| !v.is_empty()) { value["usageMetadata"] = usage; }
                        events.push(value);
                    }
                    _ => return Err(()),
                }
            }
        }
        Ok(events)
    }

    pub(super) fn feed(&mut self, value: Option<&Value>) -> Result<Vec<Value>, ()> {
        let input = self.input(value)?;
        let terminal_usage = self.terminal_usage(value);
        if self.input_stopped {
            self.completed_terminal_usage = terminal_usage;
        }
        if !self.started
            && self.destination == Operation::Messages
            && (!input.is_empty() || !self.calls.is_empty())
            && (self
                .usage
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .is_none()
                || self
                    .usage
                    .get("completion_tokens")
                    .and_then(Value::as_u64)
                    .is_none()
                || self
                    .usage
                    .get("cached_input_tokens")
                    .and_then(Value::as_u64)
                    .is_none())
        {
            return Err(());
        }
        let mut output = Vec::new();
        for event in input {
            output.extend(self.output(event)?);
        }
        Ok(output)
    }

    pub(super) fn terminal_usage(&self, value: Option<&Value>) -> Option<Value> {
        match (self.source, value) {
            (Operation::Responses, Some(event)) => {
                let kind = event.get("type").and_then(Value::as_str)?;
                let response = event.get("response")?;
                let id = self.source_id.as_deref().filter(|id| !id.is_empty())?;
                if response.get("id").and_then(Value::as_str) != Some(id) {
                    return None;
                }
                let valid = match kind {
                    "response.completed" => {
                        response.get("status").and_then(Value::as_str) == Some("completed")
                            && Operation::Responses.conversion_json_terminal(response)
                    }
                    "response.incomplete" => {
                        response.get("status").and_then(Value::as_str) == Some("incomplete")
                            && Operation::Responses.conversion_json_terminal(response)
                    }
                    "response.failed" => {
                        response.get("status").and_then(Value::as_str) == Some("failed")
                            && response.get("error").is_some_and(Value::is_object)
                    }
                    _ => false,
                };
                valid
                    .then(|| Operation::Responses.usage(response))
                    .flatten()
            }
            (Operation::Messages, Some(event))
                if event.get("type").and_then(Value::as_str) == Some("message_stop")
                    && self.source_id.is_some()
                    && self.finish.is_some()
                    && self.blocks.is_empty() =>
            {
                self.source.usage(&json!({"usage":self.claude_usage}))
            }
            (Operation::GeminiStream, None)
                if self.finish.is_some() && !self.gemini_unidentified =>
            {
                self.gemini_terminal_usage.clone()
            }
            (Operation::Chat, None) if self.finish.is_some() => self.chat_terminal_usage.clone(),
            _ => None,
        }
    }

    pub(super) fn completed_terminal_usage(&self) -> Option<Value> {
        self.completed_terminal_usage.clone()
    }

    pub(super) fn authoritative_usage(&self) -> Option<Value> {
        (self.source == Operation::Messages)
            .then(|| self.source.usage(&json!({"usage":self.claude_usage})))
            .flatten()
    }
}
