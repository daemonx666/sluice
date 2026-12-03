use crate::{audit::Audit, capabilities::Protocol, protocol::Operation};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;

const MAX_TEXT_BYTES: usize = 64 * 1024;
const MASK: &str = "[REDACTED]";

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    #[serde(default = "default_protocols")]
    protocols: BTreeSet<Protocol>,
    #[serde(default)]
    blocked_literals: BTreeSet<String>,
    #[serde(default)]
    redacted_literals: BTreeSet<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Rejection {
    Invalid,
    TooLarge,
    Blocked,
}

const PROTOCOLS: [Protocol; 7] = [
    Protocol::ChatCompletions,
    Protocol::Responses,
    Protocol::Messages,
    Protocol::Gemini,
    Protocol::BedrockConverse,
    Protocol::ResponsesWebSocket,
    Protocol::Realtime,
];

fn default_protocols() -> BTreeSet<Protocol> {
    [Protocol::ChatCompletions].into()
}

impl Policy {
    pub fn validate(&self) -> Result<(), String> {
        let size = self.blocked_literals.len() + self.redacted_literals.len();
        if self.protocols.is_empty() || !self.protocols.iter().all(|p| PROTOCOLS.contains(p)) {
            return Err("invalid request policy protocols".into());
        }
        if !(1..=16).contains(&size)
            || self
                .blocked_literals
                .iter()
                .chain(&self.redacted_literals)
                .any(|entry| {
                    !(3..=128).contains(&entry.len())
                        || entry.trim().is_empty()
                        || entry.chars().any(char::is_control)
                })
        {
            return Err("invalid chat request policy literals".into());
        }
        Ok(())
    }

    pub fn includes(&self, protocol: Protocol) -> bool {
        self.protocols.contains(&protocol)
    }

    pub fn applies_to(&self, operation: Operation) -> bool {
        self.includes(operation.protocol())
            && matches!(
                operation,
                Operation::Chat
                    | Operation::Responses
                    | Operation::ResponsesCount
                    | Operation::Messages
                    | Operation::MessagesCount
                    | Operation::GeminiGenerate
                    | Operation::GeminiStream
                    | Operation::GeminiCount
                    | Operation::GeminiCacheCreate
                    | Operation::GeminiCacheUpdate
                    | Operation::BedrockConverse
                    | Operation::BedrockConverseStream
                    | Operation::BedrockCountTokens
            )
    }

    pub fn apply(&self, operation: Operation, body: &mut Value) -> Result<usize, Rejection> {
        let mut texts = Vec::new();
        match operation {
            Operation::Chat => {
                let messages = body
                    .get_mut("messages")
                    .and_then(Value::as_array_mut)
                    .ok_or(Rejection::Invalid)?;
                message_text(messages, &["text"], &mut texts)?;
            }
            Operation::Responses | Operation::ResponsesCount => responses_text(body, &mut texts)?,
            Operation::Messages | Operation::MessagesCount => anthropic_text(body, &mut texts)?,
            Operation::GeminiGenerate
            | Operation::GeminiStream
            | Operation::GeminiCount
            | Operation::GeminiCacheCreate
            | Operation::GeminiCacheUpdate => {
                gemini_text(body, &mut texts)?;
            }
            Operation::BedrockConverse | Operation::BedrockConverseStream => {
                converse_text(body, &mut texts)?;
            }
            Operation::BedrockCountTokens => {
                let conversation = body
                    .pointer_mut("/input/converse")
                    .ok_or(Rejection::Invalid)?;
                converse_text(conversation, &mut texts)?;
            }
            _ => return Err(Rejection::Invalid),
        }
        self.scan(texts)
    }

    pub fn apply_frame(
        &self,
        protocol: Protocol,
        event: &mut Value,
        audit: &Audit,
    ) -> Result<(), (u16, &'static str)> {
        let redacted = self
            .scan_frame(protocol, event)
            .map_err(|failure| match failure {
                Rejection::Invalid => (400, "invalid_request_policy_input"),
                Rejection::TooLarge => (413, "request_policy_text_too_large"),
                Rejection::Blocked => (403, "request_policy_blocked"),
            })?;
        if redacted > 0 {
            if event.to_string().len() > crate::realtime_transport::MAX_FRAME_BYTES {
                return Err((413, "request_policy_text_too_large"));
            }
            tracing::info!(event = "request_policy_redacted", request_id = %audit.id,
                caller = %audit.caller, alias = %audit.alias, protocol = protocol.name(), redacted);
        }
        Ok(())
    }

    fn scan_frame(&self, protocol: Protocol, event: &mut Value) -> Result<usize, Rejection> {
        let mut texts = Vec::new();
        match (protocol, event.get("type").and_then(Value::as_str)) {
            (Protocol::ResponsesWebSocket, Some("response.create" | "response.steer")) => {
                responses_text(event, &mut texts)?;
            }
            (Protocol::Realtime, Some("session.update")) => {
                string(event.pointer_mut("/session/instructions"), &mut texts)?;
            }
            (Protocol::Realtime, Some("response.create")) => {
                if let Some(response) = event.get_mut("response") {
                    for (field, value) in response.as_object_mut().ok_or(Rejection::Invalid)? {
                        match field.as_str() {
                            "instructions" => string(Some(value), &mut texts)?,
                            "input" => {
                                for item in value.as_array_mut().ok_or(Rejection::Invalid)? {
                                    realtime_item_text(item, &mut texts)?;
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            (Protocol::Realtime, Some("conversation.item.create")) => {
                realtime_item_text(event.get_mut("item").ok_or(Rejection::Invalid)?, &mut texts)?;
            }
            _ => {}
        }
        self.scan(texts)
    }

    fn scan(&self, texts: Vec<&mut String>) -> Result<usize, Rejection> {
        if texts.iter().map(|value| value.len()).sum::<usize>() > MAX_TEXT_BYTES {
            return Err(Rejection::TooLarge);
        }
        for value in &texts {
            if self
                .blocked_literals
                .iter()
                .any(|literal| value.contains(literal))
            {
                return Err(Rejection::Blocked);
            }
        }
        Ok(texts.into_iter().map(|value| self.redact(value)).sum())
    }

    fn redact(&self, value: &mut String) -> usize {
        let mut spans: Vec<_> = self
            .redacted_literals
            .iter()
            .flat_map(|literal| {
                value
                    .match_indices(literal)
                    .map(|(start, matched)| (start, start + matched.len()))
            })
            .collect();
        if spans.is_empty() {
            return 0;
        }
        spans.sort_unstable();
        let mut count = 0;
        let mut replaced = String::with_capacity(value.len());
        let mut offset = 0;
        for (start, end) in spans {
            if start >= offset {
                replaced.push_str(&value[offset..start]);
                replaced.push_str(MASK);
                count += 1;
            }
            offset = offset.max(end);
        }
        replaced.push_str(&value[offset..]);
        *value = replaced;
        count
    }
}

pub fn frame_error(status: u16, reason: &'static str, request_id: &str) -> String {
    json!({
        "type": "error",
        "status": status,
        "request_id": request_id,
        "error": {"type": "invalid_request_error", "code": reason, "message": "request rejected by text policy"}
    }).to_string()
}

fn realtime_item_text<'a>(
    item: &'a mut Value,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    match item.get("type").and_then(Value::as_str) {
        Some("message") => {
            let parts = item
                .get_mut("content")
                .and_then(Value::as_array_mut)
                .ok_or(Rejection::Invalid)?;
            for part in parts {
                match part.get("type").and_then(Value::as_str) {
                    Some("input_text" | "text") => string(part.get_mut("text"), texts)?,
                    Some("input_audio") => string(part.get_mut("transcript"), texts)?,
                    _ => {}
                }
            }
            Ok(())
        }
        Some("function_call_output") => string(item.get_mut("output"), texts),
        _ => Ok(()),
    }
}

fn string<'a>(
    value: Option<&'a mut Value>,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    match value {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(text)) => {
            texts.push(text);
            Ok(())
        }
        Some(_) => Err(Rejection::Invalid),
    }
}

fn nested_text<'a>(
    value: Option<&'a mut Value>,
    types: &[&str],
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    match value {
        Some(Value::Array(parts)) => {
            for part in parts {
                if part["type"]
                    .as_str()
                    .is_some_and(|kind| types.contains(&kind))
                {
                    let Some(Value::String(text)) = part.get_mut("text") else {
                        return Err(Rejection::Invalid);
                    };
                    texts.push(text);
                }
            }
            Ok(())
        }
        other => string(other, texts),
    }
}

fn message_text<'a>(
    messages: &'a mut [Value],
    types: &[&str],
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    for message in messages {
        nested_text(message.get_mut("content"), types, texts)?;
    }
    Ok(())
}

fn responses_content<'a>(
    value: Option<&'a mut Value>,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    let Some(Value::Array(items)) = value else {
        return string(value, texts);
    };
    for item in items {
        match item["type"].as_str() {
            Some("input_text" | "output_text" | "text") => string(item.get_mut("text"), texts)?,
            Some("refusal") => string(item.get_mut("refusal"), texts)?,
            Some("function_call" | "function_call_output" | "custom_tool_call_output") => {
                responses_content(item.get_mut("output"), texts)?;
            }
            Some("message") | None => responses_content(item.get_mut("content"), texts)?,
            _ => {}
        }
    }
    Ok(())
}

fn responses_text<'a>(
    body: &'a mut Value,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    let object = body.as_object_mut().ok_or(Rejection::Invalid)?;
    for (key, value) in object {
        match key.as_str() {
            "instructions" => string(Some(value), texts)?,
            "input" => responses_content(Some(value), texts)?,
            _ => {}
        }
    }
    Ok(())
}

fn anthropic_text<'a>(
    body: &'a mut Value,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    let object = body.as_object_mut().ok_or(Rejection::Invalid)?;
    for (key, value) in object {
        match key.as_str() {
            "system" => nested_text(Some(value), &["text"], texts)?,
            "messages" => {
                for message in value.as_array_mut().ok_or(Rejection::Invalid)? {
                    match message.get_mut("content") {
                        Some(Value::Array(parts)) => {
                            for part in parts {
                                match part["type"].as_str() {
                                    Some("text") => string(part.get_mut("text"), texts)?,
                                    Some("tool_result") => {
                                        nested_text(part.get_mut("content"), &["text"], texts)?
                                    }
                                    _ => {}
                                }
                            }
                        }
                        other => string(other, texts)?,
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn gemini_parts<'a>(
    content: &'a mut Value,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    let parts = content
        .get_mut("parts")
        .and_then(Value::as_array_mut)
        .ok_or(Rejection::Invalid)?;
    for part in parts {
        string(part.get_mut("text"), texts)?;
    }
    Ok(())
}

fn gemini_text<'a>(body: &'a mut Value, texts: &mut Vec<&'a mut String>) -> Result<(), Rejection> {
    let object = body.as_object_mut().ok_or(Rejection::Invalid)?;
    for (key, value) in object {
        match key.as_str() {
            "systemInstruction" | "system_instruction" => gemini_parts(value, texts)?,
            "generateContentRequest" | "generate_content_request" => {
                gemini_text(value, texts)?;
            }
            "contents" => {
                for content in value.as_array_mut().ok_or(Rejection::Invalid)? {
                    gemini_parts(content, texts)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn converse_blocks<'a>(
    blocks: &'a mut Value,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    for block in blocks.as_array_mut().ok_or(Rejection::Invalid)? {
        if let Some(fields) = block.as_object_mut() {
            for (key, value) in fields {
                match key.as_str() {
                    "text" => string(Some(value), texts)?,
                    "guardContent" => string(value.pointer_mut("/text/text"), texts)?,
                    "toolResult" => {
                        if let Some(content) = value.get_mut("content") {
                            converse_blocks(content, texts)?;
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

fn converse_text<'a>(
    body: &'a mut Value,
    texts: &mut Vec<&'a mut String>,
) -> Result<(), Rejection> {
    let object = body.as_object_mut().ok_or(Rejection::Invalid)?;
    for (key, value) in object {
        match key.as_str() {
            "system" => converse_blocks(value, texts)?,
            "messages" => {
                for message in value.as_array_mut().ok_or(Rejection::Invalid)? {
                    let content = message.get_mut("content").ok_or(Rejection::Invalid)?;
                    converse_blocks(content, texts)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn overlapping_literals_are_masked_without_mutating_metadata() {
        let policy: Policy = serde_json::from_value(json!({
            "blocked_literals": ["do not send"],
            "redacted_literals": ["top-secret", "secret-42"],
        }))
        .unwrap();
        let mut body = json!({"messages":[{"content":"before top-secret-42 after"}], "metadata":{"name":"top-secret-42"}});
        assert_eq!(policy.apply(Operation::Chat, &mut body).ok(), Some(1));
        assert_eq!(body["messages"][0]["content"], "before [REDACTED] after");
        assert_eq!(body["metadata"]["name"], "top-secret-42");
        assert!(matches!(
            policy.apply(
                Operation::Chat,
                &mut json!({"messages":[{"content":"do not send"}]})
            ),
            Err(Rejection::Blocked)
        ));
    }
    #[test]
    fn cross_protocol_inputs_are_checked_and_metadata_is_untouched() {
        let policy: Policy = serde_json::from_value(json!({
            "protocols": ["responses", "messages", "gemini", "bedrock_converse"],
            "blocked_literals": ["forbidden"],
            "redacted_literals": ["secret"]
        }))
        .unwrap();
        assert!(!policy.applies_to(Operation::Chat));
        assert!(!policy.applies_to(Operation::ResponsesGet));
        let cases = [
            (
                Operation::Responses,
                json!({"input":[{"role":"user","content":[{"type":"input_text","text":"secret"}]}]}),
                "/input/0/content/0/text",
            ),
            (
                Operation::Messages,
                json!({"messages":[{"role":"user","content":[{"type":"tool_result","content":[{"type":"text","text":"secret"}]}]}]}),
                "/messages/0/content/0/content/0/text",
            ),
            (
                Operation::GeminiCount,
                json!({"generateContentRequest":{"systemInstruction":{"parts":[{"text":"secret"}]}}}),
                "/generateContentRequest/systemInstruction/parts/0/text",
            ),
            (
                Operation::BedrockCountTokens,
                json!({"input":{"converse":{"system":[{"guardContent":{"text":{"text":"secret"}}}]}}}),
                "/input/converse/system/0/guardContent/text/text",
            ),
        ];
        for (operation, mut body, pointer) in cases {
            body["metadata"] = json!({"ignore":"forbidden"});
            assert!(policy.applies_to(operation));
            assert_eq!(policy.apply(operation, &mut body), Ok(1));
            assert_eq!(body.pointer(pointer).and_then(Value::as_str), Some(MASK));
            assert_eq!(body["metadata"]["ignore"], "forbidden");
            *body.pointer_mut(pointer).unwrap() = json!("forbidden");
            assert_eq!(policy.apply(operation, &mut body), Err(Rejection::Blocked));
        }
    }
    #[test]
    fn websocket_checks_model_text_before_relay() {
        let policy: Policy = serde_json::from_value(json!({
            "protocols": ["responses_websocket", "realtime"],
            "blocked_literals": ["forbidden"],
            "redacted_literals": ["secret"]
        }))
        .unwrap();
        let mut steer = json!({"type":"response.steer","input":[
            {"type":"input_text","text":"secret"},
            {"type":"message","content":[{"type":"refusal","refusal":"secret"}]}
        ]});
        assert_eq!(
            policy.scan_frame(Protocol::ResponsesWebSocket, &mut steer),
            Ok(2)
        );
        assert_eq!(steer["input"][0]["text"], MASK);
        assert_eq!(steer["input"][1]["content"][0]["refusal"], MASK);
        let mut create = json!({"type":"response.create","response":{
            "instructions":"secret","input":[{"type":"message","content":[
                {"type":"input_audio","transcript":"secret","audio":"secret"}
            ]}]
        }});
        assert_eq!(policy.scan_frame(Protocol::Realtime, &mut create), Ok(2));
        assert_eq!(
            create
                .pointer("/response/input/0/content/0/audio")
                .and_then(Value::as_str),
            Some("secret")
        );
        let mut item = json!({"type":"conversation.item.create","item":{
            "type":"function_call_output","output":"forbidden"
        }});
        assert_eq!(
            policy.scan_frame(Protocol::Realtime, &mut item),
            Err(Rejection::Blocked)
        );
    }
}
