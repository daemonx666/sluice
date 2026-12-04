use super::ir::{Finish, Part, Reply, object_arguments};
use crate::protocol::Operation;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

fn text(value: Option<&Value>) -> Result<String, ()> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or(())
}
fn keys(value: &Value, allowed: &[&str]) -> Result<(), ()> {
    value
        .as_object()
        .filter(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
        .map(|_| ())
        .ok_or(())
}

pub(super) fn decode(operation: Operation, value: &Value) -> Result<Reply, ()> {
    if value.get("error").is_some_and(|v| !v.is_null()) {
        return Err(());
    }
    if value
        .pointer("/usage/completion_tokens_details/reasoning_tokens")
        .and_then(Value::as_u64)
        .is_some_and(|n| n > 0)
        || value
            .pointer("/usageMetadata/thoughtsTokenCount")
            .and_then(Value::as_u64)
            .is_some_and(|n| n > 0)
        || value
            .pointer("/usage/server_tool_use")
            .is_some_and(|v| !v.is_null())
    {
        return Err(());
    }
    let usage = operation.usage(value);
    if usage
        .as_ref()
        .and_then(Value::as_object)
        .is_some_and(|values| values.values().any(Value::is_null))
    {
        return Err(());
    }
    let mut parts = Vec::new();
    let mut ids = HashSet::new();
    let generated_prefix = format!("call_sluice_{}", uuid::Uuid::new_v4().simple());
    let (id, finish) = match operation {
        Operation::Chat => {
            keys(
                value,
                &[
                    "id",
                    "object",
                    "created",
                    "model",
                    "choices",
                    "usage",
                    "system_fingerprint",
                    "service_tier",
                ],
            )?;
            if ["system_fingerprint", "service_tier"]
                .iter()
                .any(|key| value.get(key).is_some_and(|v| !v.is_null()))
            {
                return Err(());
            }
            let choices = value
                .get("choices")
                .and_then(Value::as_array)
                .filter(|v| v.len() == 1)
                .ok_or(())?;
            let choice = &choices[0];
            if choice.get("index").and_then(Value::as_u64) != Some(0)
                || choice.get("logprobs").is_some_and(|v| !v.is_null())
            {
                return Err(());
            }
            let message = choice.get("message").ok_or(())?;
            keys(
                message,
                &["role", "content", "tool_calls", "refusal", "annotations"],
            )?;
            if message.get("role") != Some(&json!("assistant"))
                || message.get("refusal").is_some_and(|v| !v.is_null())
                || message
                    .get("annotations")
                    .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()))
            {
                return Err(());
            }
            if let Some(content) = message.get("content").filter(|v| !v.is_null()) {
                parts.push(Part::Text(content.as_str().ok_or(())?.to_owned()));
            }
            if let Some(calls) = message.get("tool_calls").filter(|v| !v.is_null()) {
                for call in calls.as_array().ok_or(())? {
                    keys(call, &["id", "type", "function"])?;
                    if call.get("type") != Some(&json!("function")) {
                        return Err(());
                    }
                    let id = text(call.get("id"))?;
                    if !ids.insert(id.clone()) {
                        return Err(());
                    }
                    let function = call.get("function").ok_or(())?;
                    keys(function, &["name", "arguments"])?;
                    parts.push(Part::Call {
                        id,
                        name: text(function.get("name"))?,
                        arguments: object_arguments(
                            function
                                .get("arguments")
                                .and_then(Value::as_str)
                                .ok_or(())?,
                        )?,
                    });
                }
            }
            let finish = match choice.get("finish_reason").and_then(Value::as_str) {
                Some("stop") => Finish::Stop,
                Some("length") => Finish::Length,
                Some("tool_calls") => Finish::ToolCalls,
                Some("content_filter") => Finish::Safety,
                _ => return Err(()),
            };
            (text(value.get("id"))?, finish)
        }
        Operation::Messages => {
            keys(
                value,
                &[
                    "id",
                    "type",
                    "role",
                    "model",
                    "content",
                    "stop_reason",
                    "stop_sequence",
                    "usage",
                ],
            )?;
            if value.get("type") != Some(&json!("message"))
                || value.get("role") != Some(&json!("assistant"))
                || value.get("stop_sequence").is_some_and(|v| !v.is_null())
            {
                return Err(());
            }
            for block in value.get("content").and_then(Value::as_array).ok_or(())? {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        keys(block, &["type", "text"])?;
                        parts.push(Part::Text(
                            block
                                .get("text")
                                .and_then(Value::as_str)
                                .ok_or(())?
                                .to_owned(),
                        ));
                    }
                    Some("tool_use") => {
                        keys(block, &["type", "id", "name", "input"])?;
                        let id = text(block.get("id"))?;
                        if !ids.insert(id.clone()) {
                            return Err(());
                        }
                        parts.push(Part::Call {
                            id,
                            name: text(block.get("name"))?,
                            arguments: block
                                .get("input")
                                .filter(|v| v.is_object())
                                .ok_or(())?
                                .clone(),
                        });
                    }
                    _ => return Err(()),
                }
            }
            let finish = match value.get("stop_reason").and_then(Value::as_str) {
                Some("end_turn") => Finish::Stop,
                Some("max_tokens") => Finish::Length,
                Some("tool_use") => Finish::ToolCalls,
                _ => return Err(()),
            };
            (text(value.get("id"))?, finish)
        }
        Operation::GeminiGenerate => {
            keys(
                value,
                &[
                    "responseId",
                    "modelVersion",
                    "candidates",
                    "usageMetadata",
                    "promptFeedback",
                ],
            )?;
            if value
                .get("promptFeedback")
                .is_some_and(|v| !v.is_null() && v.as_object().is_none_or(|v| !v.is_empty()))
            {
                return Err(());
            }
            let candidate = value
                .get("candidates")
                .and_then(Value::as_array)
                .filter(|v| v.len() == 1)
                .and_then(|v| v.first())
                .ok_or(())?;
            keys(
                candidate,
                &["index", "content", "finishReason", "safetyRatings"],
            )?;
            if candidate
                .get("safetyRatings")
                .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|v| !v.is_empty()))
            {
                return Err(());
            }
            if candidate
                .get("index")
                .is_some_and(|v| v.as_u64() != Some(0))
            {
                return Err(());
            }
            if let Some(content) = candidate.get("content") {
                keys(content, &["role", "parts"])?;
                if content.get("role").is_some_and(|v| v != "model") {
                    return Err(());
                }
                for part in content.get("parts").and_then(Value::as_array).ok_or(())? {
                    keys(part, &["text", "functionCall"])?;
                    if part.as_object().ok_or(())?.len() != 1 {
                        return Err(());
                    }
                    if let Some(value) = part.get("text") {
                        parts.push(Part::Text(value.as_str().ok_or(())?.to_owned()));
                    } else if let Some(call) = part.get("functionCall") {
                        keys(call, &["id", "name", "args"])?;
                        let id = call
                            .get("id")
                            .map(|v| text(Some(v)))
                            .transpose()?
                            .unwrap_or_else(|| format!("{generated_prefix}_{}", ids.len() + 1));
                        if !ids.insert(id.clone()) {
                            return Err(());
                        }
                        parts.push(Part::Call {
                            id,
                            name: text(call.get("name"))?,
                            arguments: call
                                .get("args")
                                .filter(|v| v.is_object())
                                .ok_or(())?
                                .clone(),
                        });
                    } else {
                        return Err(());
                    }
                }
            }
            let finish = match candidate.get("finishReason").and_then(Value::as_str) {
                Some("STOP") if ids.is_empty() => Finish::Stop,
                Some("STOP") => Finish::ToolCalls,
                Some("MAX_TOKENS") => Finish::Length,
                Some("SAFETY") => Finish::Safety,
                _ => return Err(()),
            };
            (
                value
                    .get("responseId")
                    .and_then(Value::as_str)
                    .filter(|v| !v.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("sluice_{}", uuid::Uuid::new_v4().simple())),
                finish,
            )
        }
        _ => return Err(()),
    };
    if (finish == Finish::ToolCalls) != !ids.is_empty() {
        return Err(());
    }
    if parts.is_empty() && finish != Finish::Safety {
        return Err(());
    }
    Ok(Reply {
        id,
        parts,
        finish,
        usage,
    })
}

pub(super) fn encode(operation: Operation, reply: &Reply, model: &str) -> Result<Value, ()> {
    let mut text_content = String::new();
    let mut calls = Vec::new();
    let mut content = Vec::new();
    let mut gemini_parts = Vec::new();
    let mut calls_started = false;
    for part in &reply.parts {
        match part {
            Part::Text(text) if !calls_started => {
                text_content.push_str(text);
                content.push(json!({"type":"text","text":text}));
                gemini_parts.push(json!({"text":text}));
            }
            Part::Call {
                id,
                name,
                arguments,
            } => {
                calls_started = true;
                calls.push(json!({"id":id,"type":"function","function":{"name":name,"arguments":serde_json::to_string(arguments).map_err(|_| ())?}}));
                content.push(json!({"type":"tool_use","id":id,"name":name,"input":arguments}));
                gemini_parts.push(json!({"functionCall":{"id":id,"name":name,"args":arguments}}));
            }
            _ => return Err(()),
        }
    }
    match operation {
        Operation::Chat => {
            let finish = match reply.finish {
                Finish::Stop => "stop",
                Finish::Length => "length",
                Finish::ToolCalls => "tool_calls",
                Finish::Safety => "content_filter",
            };
            let mut message = json!({"role":"assistant","content":if text_content.is_empty() && !calls.is_empty() { Value::Null } else { json!(text_content) }});
            if !calls.is_empty() {
                message["tool_calls"] = Value::Array(calls);
            }
            let created = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| ())?
                .as_secs();
            let mut value = json!({"id":reply.id,"object":"chat.completion","created":created,"model":model,"choices":[{"index":0,"message":message,"finish_reason":finish,"logprobs":null}]});
            if let Some(usage) = &reply.usage {
                let mut mapped = json!({});
                for key in ["prompt_tokens", "completion_tokens", "total_tokens"] {
                    if let Some(v) = usage.get(key) {
                        mapped[key] = v.clone();
                    }
                }
                if mapped.get("total_tokens").is_none()
                    && let (Some(input), Some(output)) = (
                        mapped.get("prompt_tokens").and_then(Value::as_u64),
                        mapped.get("completion_tokens").and_then(Value::as_u64),
                    )
                    && let Some(total) = input.checked_add(output)
                {
                    mapped["total_tokens"] = json!(total);
                }
                if let Some(cached) = usage.get("cached_input_tokens") {
                    mapped["prompt_tokens_details"] = json!({"cached_tokens":cached});
                }
                value["usage"] = mapped;
            }
            Ok(value)
        }
        Operation::Messages => {
            let stop = match reply.finish {
                Finish::Stop => "end_turn",
                Finish::Length => "max_tokens",
                Finish::ToolCalls => "tool_use",
                Finish::Safety => return Err(()),
            };
            let mut value = json!({"id":reply.id,"type":"message","role":"assistant","model":model,"content":content,"stop_reason":stop,"stop_sequence":null});
            {
                let usage = reply.usage.as_ref().ok_or(())?;
                let input = usage
                    .get("prompt_tokens")
                    .and_then(Value::as_u64)
                    .ok_or(())?;
                let output = usage
                    .get("completion_tokens")
                    .and_then(Value::as_u64)
                    .ok_or(())?;
                let read = usage
                    .get("cached_input_tokens")
                    .and_then(Value::as_u64)
                    .ok_or(())?;
                let write = usage
                    .get("cache_write_input_tokens")
                    .and_then(Value::as_u64);
                let uncached = input
                    .checked_sub(read)
                    .and_then(|v| v.checked_sub(write.unwrap_or(0)))
                    .ok_or(())?;
                value["usage"] = json!({"input_tokens":uncached,"output_tokens":output});
                value["usage"]["cache_read_input_tokens"] = json!(read);
                if let Some(write) = write {
                    value["usage"]["cache_creation_input_tokens"] = json!(write);
                }
            }
            Ok(value)
        }
        Operation::GeminiGenerate => {
            let finish = match reply.finish {
                Finish::Stop | Finish::ToolCalls => "STOP",
                Finish::Length => "MAX_TOKENS",
                Finish::Safety => "SAFETY",
            };
            let mut value = json!({"responseId":reply.id,"modelVersion":model,"candidates":[{"index":0,"content":{"role":"model","parts":gemini_parts},"finishReason":finish}]});
            if let Some(usage) = &reply.usage {
                let mut mapped = json!({});
                for (from, to) in [
                    ("prompt_tokens", "promptTokenCount"),
                    ("completion_tokens", "candidatesTokenCount"),
                    ("total_tokens", "totalTokenCount"),
                    ("cached_input_tokens", "cachedContentTokenCount"),
                ] {
                    if let Some(v) = usage.get(from) {
                        mapped[to] = v.clone();
                    }
                }
                value["usageMetadata"] = mapped;
            }
            Ok(value)
        }
        _ => Err(()),
    }
}
