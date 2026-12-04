use super::protocol::{
    claude_usage, eligible_reply, fields, gemini_content, numbers, response_envelope, usage,
    valid_id,
};
use crate::protocol::Operation;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

type Hash = [u8; 32];
fn hash(value: &str) -> Hash {
    Sha256::digest(value.as_bytes()).into()
}
fn id(value: Option<&Value>) -> Option<Hash> {
    if !valid_id(value) {
        return None;
    }
    Some(hash(value?.as_str()?))
}
fn zero_index(value: &Value, field: &str) -> bool {
    value.get(field).and_then(Value::as_u64) == Some(0)
}
fn no_extra(value: &Value, allowed: &[&str]) -> bool {
    fields(value, allowed)
}

pub struct Validator {
    operation: Operation,
    stage: u8,
    resource_id: Option<Hash>,
    item_id: Option<Hash>,
    text: Sha256,
    usage: Option<Value>,
    claude: Map<String, Value>,
    saw_text: bool,
    sequence: Option<u64>,
    no_sequence: bool,
}

impl Validator {
    pub fn new(operation: Operation) -> Self {
        Self {
            operation,
            stage: 0,
            resource_id: None,
            item_id: None,
            text: Sha256::new(),
            usage: None,
            claude: Map::new(),
            saw_text: false,
            sequence: None,
            no_sequence: false,
        }
    }

    fn stable_id(slot: &mut Option<Hash>, value: Option<&Value>) -> bool {
        let Some(next) = id(value) else { return false };
        match slot {
            Some(old) => *old == next,
            None => {
                *slot = Some(next);
                true
            }
        }
    }

    pub fn observe(&mut self, value: &Value) -> bool {
        match self.operation {
            Operation::Chat => self.chat(value),
            Operation::Responses => self.responses(value),
            Operation::Messages => self.messages(value),
            Operation::GeminiStream => self.gemini(value),
            _ => false,
        }
    }

    pub fn finish(&self) -> Option<Value> {
        let done = match self.operation {
            Operation::Chat => self.stage == 1 && self.saw_text,
            Operation::Responses => self.stage == 8,
            Operation::Messages => self.stage == 5,
            Operation::GeminiStream => self.stage == 1,
            _ => false,
        };
        let mut value = self.usage.clone().filter(|_| done)?;
        if let Some(object) = value.as_object_mut() {
            object.remove("cache_write_input_tokens");
            object.insert("cached_input_tokens".into(), json!(0));
        }
        Some(value)
    }

    fn chat(&mut self, v: &Value) -> bool {
        if !no_extra(
            v,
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
        ) || !Self::stable_id(&mut self.resource_id, v.get("id"))
        {
            return false;
        }
        let Some(choices) = v.get("choices").and_then(Value::as_array) else {
            return false;
        };
        if choices.is_empty() {
            let Some(raw) = v.get("usage").filter(|v| !v.is_null()) else {
                return false;
            };
            if self.stage != 1 || self.usage.is_some() || !chat_usage(raw) {
                return false;
            }
            self.usage = self.operation.usage(v);
            return self.usage.is_some();
        }
        if choices.len() != 1 || self.stage != 0 || self.usage.is_some() {
            return false;
        }
        let choice = &choices[0];
        if !no_extra(choice, &["index", "delta", "finish_reason", "logprobs"])
            || !zero_index(choice, "index")
            || choice.get("logprobs").is_some_and(|v| !v.is_null())
        {
            return false;
        }
        let Some(delta) = choice.get("delta") else {
            return false;
        };
        if !no_extra(delta, &["role", "content"])
            || delta
                .get("role")
                .is_some_and(|v| v.as_str() != Some("assistant"))
            || delta
                .get("content")
                .is_some_and(|v| !v.is_string() && !v.is_null())
        {
            return false;
        }
        if delta.get("content").is_some_and(Value::is_string) {
            self.saw_text = true;
        }
        let finished = match choice.get("finish_reason") {
            None | Some(Value::Null) => true,
            Some(v) if v.as_str() == Some("stop") => {
                self.stage = 1;
                true
            }
            _ => false,
        };
        if !finished {
            return false;
        }
        if let Some(raw) = v.get("usage").filter(|v| !v.is_null()) {
            if self.stage != 1 || !chat_usage(raw) {
                return false;
            }
            self.usage = self.operation.usage(v);
        }
        true
    }

    fn messages(&mut self, v: &Value) -> bool {
        match v.get("type").and_then(Value::as_str) {
            Some("ping") => no_extra(v, &["type"]),
            Some("message_start") if self.stage == 0 => {
                let Some(message) = v.get("message") else {
                    return false;
                };
                if !no_extra(v, &["type", "message"])
                    || !no_extra(
                        message,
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
                    )
                    || !Self::stable_id(&mut self.resource_id, message.get("id"))
                    || message.get("type").and_then(Value::as_str) != Some("message")
                    || message.get("role").and_then(Value::as_str) != Some("assistant")
                    || !message
                        .get("content")
                        .and_then(Value::as_array)
                        .is_some_and(Vec::is_empty)
                    || !message.get("stop_reason").is_none_or(Value::is_null)
                    || !message.get("stop_sequence").is_none_or(Value::is_null)
                    || !message.get("usage").is_some_and(|u| {
                        numbers(
                            u,
                            &["input_tokens", "output_tokens"],
                            &["cache_read_input_tokens", "cache_creation_input_tokens"],
                        )
                    })
                {
                    return false;
                }
                self.claude = message["usage"].as_object().unwrap().clone();
                self.stage = 1;
                true
            }
            Some("content_block_start") if self.stage == 1 => {
                let block = &v["content_block"];
                if !no_extra(v, &["type", "index", "content_block"])
                    || !zero_index(v, "index")
                    || !no_extra(block, &["type", "text"])
                    || block.get("type").and_then(Value::as_str) != Some("text")
                    || block.get("text").and_then(Value::as_str) != Some("")
                {
                    return false;
                }
                self.stage = 2;
                true
            }
            Some("content_block_delta") if self.stage == 2 => {
                let delta = &v["delta"];
                no_extra(v, &["type", "index", "delta"])
                    && zero_index(v, "index")
                    && no_extra(delta, &["type", "text"])
                    && delta.get("type").and_then(Value::as_str) == Some("text_delta")
                    && delta.get("text").is_some_and(Value::is_string)
            }
            Some("content_block_stop") if self.stage == 2 => {
                if !no_extra(v, &["type", "index"]) || !zero_index(v, "index") {
                    return false;
                }
                self.stage = 3;
                true
            }
            Some("message_delta") if self.stage == 3 => {
                let delta = &v["delta"];
                let Some(raw) = v.get("usage") else {
                    return false;
                };
                if !no_extra(v, &["type", "delta", "usage"])
                    || !no_extra(delta, &["stop_reason", "stop_sequence"])
                    || delta.get("stop_reason").and_then(Value::as_str) != Some("end_turn")
                    || !delta.get("stop_sequence").is_none_or(Value::is_null)
                    || !numbers(
                        raw,
                        &["output_tokens"],
                        &[
                            "input_tokens",
                            "cache_read_input_tokens",
                            "cache_creation_input_tokens",
                        ],
                    )
                {
                    return false;
                }
                for key in [
                    "input_tokens",
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                ] {
                    if raw
                        .get(key)
                        .is_some_and(|v| Some(v) != self.claude.get(key))
                    {
                        return false;
                    }
                }
                self.claude.extend(raw.as_object().unwrap().clone());
                let full = json!({"type":"message", "usage":self.claude});
                let Some(normalized) = claude_usage(&full) else {
                    return false;
                };
                self.usage = Some(normalized);
                self.stage = 4;
                true
            }
            Some("message_stop") if self.stage == 4 => {
                if !no_extra(v, &["type"]) {
                    return false;
                }
                self.stage = 5;
                true
            }
            _ => false,
        }
    }

    fn gemini(&mut self, v: &Value) -> bool {
        if !no_extra(
            v,
            &["responseId", "modelVersion", "candidates", "usageMetadata"],
        ) {
            return false;
        }
        if let Some(response_id) = v.get("responseId")
            && !Self::stable_id(&mut self.resource_id, Some(response_id))
        {
            return false;
        }
        if v.get("usageMetadata").is_some() {
            let final_chunk = v
                .pointer("/candidates/0/finishReason")
                .and_then(Value::as_str)
                == Some("STOP");
            if self.usage.is_some()
                || (self.stage != 1 && !final_chunk)
                || !usage(Operation::GeminiStream, v)
            {
                return false;
            }
            self.usage = Operation::GeminiStream.usage(v);
        }
        let Some(candidates) = v.get("candidates").and_then(Value::as_array) else {
            return self.usage.is_some() && self.stage == 1;
        };
        if candidates.len() != 1 || self.stage != 0 {
            return false;
        }
        let item = &candidates[0];
        if !no_extra(item, &["index", "content", "finishReason"])
            || item.get("index").is_some_and(|v| v.as_u64() != Some(0))
            || item
                .pointer("/content/role")
                .is_some_and(|v| v.as_str() != Some("model"))
            || !item.get("content").is_some_and(gemini_content)
        {
            return false;
        }
        match item.get("finishReason") {
            None => true,
            Some(v) if v.as_str() == Some("STOP") => {
                self.stage = 1;
                true
            }
            _ => false,
        }
    }

    fn responses(&mut self, v: &Value) -> bool {
        let Some(kind) = v.get("type").and_then(Value::as_str) else {
            return false;
        };
        match v.get("sequence_number") {
            Some(value) => {
                let Some(next) = value.as_u64() else {
                    return false;
                };
                if self.no_sequence
                    || self
                        .sequence
                        .is_some_and(|previous| previous.checked_add(1) != Some(next))
                {
                    return false;
                }
                self.sequence = Some(next);
            }
            None => {
                if self.sequence.is_some() {
                    return false;
                }
                self.no_sequence = true;
            }
        }
        match kind {
            "response.created" if self.stage == 0 => {
                if !no_extra(v, &["type", "sequence_number", "response"])
                    || !response_progress(&v["response"])
                    || !Self::stable_id(&mut self.resource_id, v.pointer("/response/id"))
                    || v.pointer("/response/status").and_then(Value::as_str) != Some("in_progress")
                    || !v
                        .pointer("/response/output")
                        .and_then(Value::as_array)
                        .is_some_and(Vec::is_empty)
                {
                    return false;
                }
                self.stage = 1;
                true
            }
            "response.in_progress" if self.stage == 1 => {
                no_extra(v, &["type", "sequence_number", "response"])
                    && response_progress(&v["response"])
                    && id(v.pointer("/response/id")) == self.resource_id
                    && v.pointer("/response/status").and_then(Value::as_str) == Some("in_progress")
            }
            "response.output_item.added" if self.stage == 1 => {
                let item = &v["item"];
                if !no_extra(v, &["type", "sequence_number", "output_index", "item"])
                    || !zero_index(v, "output_index")
                    || !no_extra(item, &["id", "type", "role", "status", "content"])
                    || !Self::stable_id(&mut self.item_id, item.get("id"))
                    || item.get("type").and_then(Value::as_str) != Some("message")
                    || item.get("role").and_then(Value::as_str) != Some("assistant")
                    || item.get("status").and_then(Value::as_str) != Some("in_progress")
                    || !item
                        .get("content")
                        .and_then(Value::as_array)
                        .is_some_and(Vec::is_empty)
                {
                    return false;
                }
                self.stage = 2;
                true
            }
            "response.content_part.added" if self.stage == 2 => {
                let part = &v["part"];
                if !self.response_position(v, &["part"])
                    || !no_extra(part, &["type", "text", "annotations"])
                    || part.get("type").and_then(Value::as_str) != Some("output_text")
                    || part.get("text").and_then(Value::as_str) != Some("")
                    || part
                        .get("annotations")
                        .is_some_and(|a| !a.as_array().is_some_and(Vec::is_empty))
                {
                    return false;
                }
                self.stage = 3;
                true
            }
            "response.output_text.delta" if self.stage == 3 => {
                if !self.response_position(v, &["delta", "logprobs"])
                    || v.get("logprobs")
                        .is_some_and(|a| !a.as_array().is_some_and(Vec::is_empty))
                {
                    return false;
                }
                let Some(text) = v.get("delta").and_then(Value::as_str) else {
                    return false;
                };
                self.text.update(text.as_bytes());
                true
            }
            "response.output_text.done" if self.stage == 3 => {
                if !self.response_position(v, &["text", "logprobs"])
                    || v.get("logprobs")
                        .is_some_and(|a| !a.as_array().is_some_and(Vec::is_empty))
                    || v.get("text").and_then(Value::as_str).map(hash)
                        != Some(self.text.clone().finalize().into())
                {
                    return false;
                }
                self.stage = 4;
                true
            }
            "response.content_part.done" if self.stage == 4 => {
                let part = &v["part"];
                if !self.response_position(v, &["part"])
                    || !no_extra(part, &["type", "text", "annotations"])
                    || part.get("type").and_then(Value::as_str) != Some("output_text")
                    || part.get("text").and_then(Value::as_str).map(hash)
                        != Some(self.text.clone().finalize().into())
                    || part
                        .get("annotations")
                        .is_some_and(|a| !a.as_array().is_some_and(Vec::is_empty))
                {
                    return false;
                }
                self.stage = 5;
                true
            }
            "response.output_item.done" if self.stage == 5 => {
                let item = &v["item"];
                if !no_extra(v, &["type", "sequence_number", "output_index", "item"])
                    || !zero_index(v, "output_index")
                    || id(item.get("id")) != self.item_id
                    || !response_item(item)
                    || item
                        .pointer("/content/0/text")
                        .and_then(Value::as_str)
                        .map(hash)
                        != Some(self.text.clone().finalize().into())
                    || item.get("content").and_then(Value::as_array).map(Vec::len) != Some(1)
                {
                    return false;
                }
                self.stage = 6;
                true
            }
            "response.completed" if self.stage == 6 => {
                let response = &v["response"];
                if !no_extra(v, &["type", "sequence_number", "response"])
                    || id(response.get("id")) != self.resource_id
                    || !eligible_reply(Operation::Responses, response)
                    || response
                        .get("output")
                        .and_then(Value::as_array)
                        .map(Vec::len)
                        != Some(1)
                    || id(response.pointer("/output/0/id")) != self.item_id
                    || response
                        .pointer("/output/0/content")
                        .and_then(Value::as_array)
                        .map(Vec::len)
                        != Some(1)
                    || response
                        .pointer("/output/0/content/0/text")
                        .and_then(Value::as_str)
                        .map(hash)
                        != Some(self.text.clone().finalize().into())
                {
                    return false;
                }
                self.usage = Operation::Responses.usage(response);
                self.stage = 8;
                true
            }
            _ => false,
        }
    }

    fn response_position(&self, v: &Value, extra: &[&str]) -> bool {
        let allowed = [
            "type",
            "sequence_number",
            "item_id",
            "output_index",
            "content_index",
        ]
        .into_iter()
        .chain(extra.iter().copied())
        .collect::<Vec<_>>();
        no_extra(v, &allowed)
            && zero_index(v, "output_index")
            && zero_index(v, "content_index")
            && id(v.get("item_id")) == self.item_id
    }
}

fn response_progress(value: &Value) -> bool {
    no_extra(
        value,
        &[
            "id",
            "object",
            "created_at",
            "status",
            "model",
            "output",
            "usage",
            "error",
            "incomplete_details",
            "instructions",
            "max_output_tokens",
            "parallel_tool_calls",
            "previous_response_id",
            "store",
            "temperature",
            "text",
            "tool_choice",
            "tools",
            "top_p",
            "truncation",
            "user",
            "metadata",
            "service_tier",
        ],
    ) && response_envelope(value)
        && value.get("error").is_none_or(Value::is_null)
        && value.get("previous_response_id").is_none_or(Value::is_null)
        && value.get("store").is_none_or(|v| v == &Value::Bool(false))
        && value
            .get("tools")
            .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
        && value
            .get("output")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
}

fn chat_usage(raw: &Value) -> bool {
    no_extra(
        raw,
        &[
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "prompt_tokens_details",
            "completion_tokens_details",
        ],
    ) && raw
        .get("prompt_tokens_details")
        .is_none_or(|v| numbers(v, &[], &["cached_tokens"]))
        && raw.get("completion_tokens_details").is_none_or(|v| {
            numbers(v, &[], &["reasoning_tokens"])
                && v.get("reasoning_tokens")
                    .is_none_or(|n| n.as_u64() == Some(0))
        })
        && raw
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .zip(raw.get("completion_tokens").and_then(Value::as_u64))
            .and_then(|(a, b)| a.checked_add(b))
            .filter(|n| *n <= i64::MAX as u64)
            == raw.get("total_tokens").and_then(Value::as_u64)
        && raw.get("total_tokens").and_then(Value::as_u64).is_some()
        && raw
            .pointer("/prompt_tokens_details/cached_tokens")
            .and_then(Value::as_u64)
            .is_none_or(|n| n <= raw["prompt_tokens"].as_u64().unwrap_or(0))
}

fn response_item(item: &Value) -> bool {
    no_extra(item, &["id", "type", "role", "status", "content"])
        && valid_id(item.get("id"))
        && item.get("type").and_then(Value::as_str) == Some("message")
        && item.get("role").and_then(Value::as_str) == Some("assistant")
        && item.get("status").and_then(Value::as_str) == Some("completed")
        && item
            .get("content")
            .and_then(Value::as_array)
            .is_some_and(|parts| {
                parts.len() == 1
                    && parts.iter().all(|part| {
                        no_extra(part, &["type", "text", "annotations"])
                            && part.get("type").and_then(Value::as_str) == Some("output_text")
                            && part.get("text").is_some_and(Value::is_string)
                            && part
                                .get("annotations")
                                .is_none_or(|a| a.as_array().is_some_and(Vec::is_empty))
                    })
            })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_requires_successful_stop_and_authoritative_usage() {
        let first = json!({"id":"old","choices":[{"index":0,"delta":{"role":"assistant","content":"hello"},"finish_reason":null}]});
        let final_chunk = json!({"id":"old","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}});
        let mut validator = Validator::new(Operation::Chat);
        assert!(validator.observe(&first));
        assert!(validator.finish().is_none());
        assert!(validator.observe(&final_chunk));
        assert_eq!(validator.finish().unwrap()["total_tokens"], 5);
        let mut bad = Validator::new(Operation::Chat);
        assert!(bad.observe(&first));
        let mut truncated = final_chunk.clone();
        truncated["choices"][0]["finish_reason"] = json!("length");
        assert!(!bad.observe(&truncated));
        assert!(bad.finish().is_none());
        let mut tool = first.clone();
        tool["choices"][0]["delta"]["tool_calls"] = json!([]);
        assert!(!Validator::new(Operation::Chat).observe(&tool));
    }

    #[test]
    fn claude_stream_keeps_cache_usage_as_logical_tokens() {
        let mut v = Validator::new(Operation::Messages);
        for event in [
            json!({"type":"message_start","message":{"id":"old","type":"message","role":"assistant","content":[],"usage":{"input_tokens":3,"output_tokens":0,"cache_read_input_tokens":4,"cache_creation_input_tokens":5}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
            json!({"type":"message_stop"}),
        ] {
            assert!(v.observe(&event));
        }
        let usage = v.finish().unwrap();
        assert_eq!(usage["prompt_tokens"], 12);
        assert_eq!(usage["completion_tokens"], 2);
        assert_eq!(usage["total_tokens"], 14);
        assert_eq!(usage["cached_input_tokens"], 0);
        assert!(usage.get("cache_write_input_tokens").is_none());
    }

    #[test]
    fn gemini_rejects_bad_terminal_and_unknown_fields() {
        let good = json!({"responseId":"old","candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"hello"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2,"totalTokenCount":5,"cachedContentTokenCount":1}});
        let mut v = Validator::new(Operation::GeminiStream);
        assert!(v.observe(&good));
        assert_eq!(v.finish().unwrap()["prompt_tokens"], 3);
        let mut bad = good.clone();
        bad["candidates"][0]["finishReason"] = json!("SAFETY");
        assert!(!Validator::new(Operation::GeminiStream).observe(&bad));
        bad = good;
        bad["candidates"][0]["content"]["parts"][0]["thoughtSignature"] = json!("opaque");
        assert!(!Validator::new(Operation::GeminiStream).observe(&bad));
    }

    #[test]
    fn responses_requires_matching_item_references_and_completed_text() {
        let item = json!({"id":"item","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello","annotations":[]}]});
        let events = vec![
            json!({"type":"response.created","sequence_number":0,"response":{"id":"resp","status":"in_progress","output":[]}}),
            json!({"type":"response.output_item.added","sequence_number":1,"output_index":0,"item":{"id":"item","type":"message","role":"assistant","status":"in_progress","content":[]}}),
            json!({"type":"response.content_part.added","sequence_number":2,"item_id":"item","output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}),
            json!({"type":"response.output_text.delta","sequence_number":3,"item_id":"item","output_index":0,"content_index":0,"delta":"hello"}),
            json!({"type":"response.output_text.done","sequence_number":4,"item_id":"item","output_index":0,"content_index":0,"text":"hello"}),
            json!({"type":"response.content_part.done","sequence_number":5,"item_id":"item","output_index":0,"content_index":0,"part":{"type":"output_text","text":"hello","annotations":[]}}),
            json!({"type":"response.output_item.done","sequence_number":6,"output_index":0,"item":item}),
            json!({"type":"response.completed","sequence_number":7,"response":{"id":"resp","status":"completed","output":[item],"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}),
        ];
        let mut valid = Validator::new(Operation::Responses);
        for event in &events {
            assert!(valid.observe(event), "{event}");
        }
        assert_eq!(valid.finish().unwrap()["total_tokens"], 5);
        let mut mismatched = Validator::new(Operation::Responses);
        for event in &events[..3] {
            assert!(mismatched.observe(event));
        }
        let mut bad = events[3].clone();
        bad["item_id"] = json!("different");
        assert!(!mismatched.observe(&bad));
        assert!(mismatched.finish().is_none());
    }
}
