use crate::protocol::Operation;
use serde_json::{Value, json};

pub(super) fn fields(value: &Value, allowed: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
}

fn text_parts(value: &Value) -> bool {
    value.as_array().is_some_and(|parts| {
        !parts.is_empty()
            && parts.iter().all(|part| {
                fields(part, &["text"]) && part.get("text").is_some_and(Value::is_string)
            })
    })
}

pub(super) fn gemini_content(value: &Value) -> bool {
    fields(value, &["role", "parts"])
        && value
            .get("role")
            .is_none_or(|role| matches!(role.as_str(), Some("user" | "model")))
        && value.get("parts").is_some_and(text_parts)
}

fn messages(value: &Value) -> bool {
    value.as_array().is_some_and(|items| {
        !items.is_empty()
            && items.iter().all(|item| {
                fields(item, &["role", "content"])
                    && matches!(
                        item.get("role").and_then(Value::as_str),
                        Some("user" | "assistant")
                    )
                    && item.get("content").is_some_and(|content| {
                        content.is_string()
                            || content.as_array().is_some_and(|parts| {
                                !parts.is_empty()
                                    && parts.iter().all(|part| {
                                        fields(part, &["type", "text"])
                                            && part.get("type").and_then(Value::as_str)
                                                == Some("text")
                                            && part.get("text").is_some_and(Value::is_string)
                                    })
                            })
                    })
            })
    })
}

fn responses_input(value: &Value) -> bool {
    value.is_string()
        || value.as_array().is_some_and(|items| {
            !items.is_empty()
                && items.iter().all(|item| {
                    fields(item, &["type", "role", "content"])
                        && item
                            .get("type")
                            .is_none_or(|v| v.as_str() == Some("message"))
                        && matches!(
                            item.get("role").and_then(Value::as_str),
                            Some("user" | "system" | "developer" | "assistant")
                        )
                        && item.get("content").is_some_and(|content| {
                            content.is_string()
                                || content.as_array().is_some_and(|parts| {
                                    !parts.is_empty()
                                        && parts.iter().all(|part| {
                                            fields(part, &["type", "text"])
                                                && (part.get("type").and_then(Value::as_str)
                                                    == Some("input_text")
                                                    || (item.get("role").and_then(Value::as_str)
                                                        == Some("assistant")
                                                        && part
                                                            .get("type")
                                                            .and_then(Value::as_str)
                                                            == Some("output_text")))
                                                && part.get("text").is_some_and(Value::is_string)
                                        })
                                })
                        })
                })
        })
}

pub(super) fn valid_id(value: Option<&Value>) -> bool {
    value
        .and_then(Value::as_str)
        .is_some_and(|id| !id.is_empty() && id.len() <= 512 && !id.chars().any(char::is_control))
}

pub(super) fn response_envelope(value: &Value) -> bool {
    value
        .get("metadata")
        .is_none_or(|v| v.is_null() || v.as_object().is_some_and(|o| o.is_empty()))
        && value
            .get("instructions")
            .is_none_or(|v| v.is_null() || v.is_string())
        && value
            .get("tool_choice")
            .is_none_or(|v| v.is_null() || matches!(v.as_str(), Some("auto" | "none")))
        && value.get("text").is_none_or(|v| {
            v.is_null()
                || (fields(v, &["format", "verbosity"])
                    && v.get("verbosity").is_none_or(Value::is_string)
                    && v.get("format").is_none_or(|format| {
                        fields(format, &["type"])
                            && format.get("type").and_then(Value::as_str) == Some("text")
                    }))
        })
}

pub fn eligible_request(operation: Operation, value: &Value) -> bool {
    match operation {
        Operation::Chat => super::eligible_request(value),
        Operation::Responses => {
            fields(
                value,
                &[
                    "model",
                    "input",
                    "store",
                    "stream",
                    "instructions",
                    "temperature",
                    "top_p",
                    "max_output_tokens",
                    "user",
                ],
            ) && value.get("store") == Some(&Value::Bool(false))
                && value.get("input").is_some_and(responses_input)
                && value.get("instructions").is_none_or(Value::is_string)
        }
        Operation::Messages => {
            fields(
                value,
                &[
                    "model",
                    "messages",
                    "system",
                    "max_tokens",
                    "stream",
                    "temperature",
                    "top_p",
                    "top_k",
                    "stop_sequences",
                    "metadata",
                ],
            ) && value.get("messages").is_some_and(messages)
                && value.get("system").is_none_or(Value::is_string)
                && value
                    .get("metadata")
                    .is_none_or(|v| fields(v, &["user_id"]))
        }
        Operation::GeminiGenerate | Operation::GeminiStream => {
            fields(
                value,
                &[
                    "contents",
                    "systemInstruction",
                    "generationConfig",
                    "safetySettings",
                ],
            ) && value
                .get("contents")
                .and_then(Value::as_array)
                .is_some_and(|contents| !contents.is_empty() && contents.iter().all(gemini_content))
                && value.get("systemInstruction").is_none_or(gemini_content)
                && value.get("generationConfig").is_none_or(|v| {
                    fields(
                        v,
                        &[
                            "temperature",
                            "topP",
                            "topK",
                            "candidateCount",
                            "maxOutputTokens",
                            "stopSequences",
                            "seed",
                        ],
                    )
                })
                && value.get("safetySettings").is_none()
        }
        _ => false,
    }
}

pub(super) fn numbers(value: &Value, required: &[&str], optional: &[&str]) -> bool {
    fields(
        value,
        &required.iter().chain(optional).copied().collect::<Vec<_>>(),
    ) && required.iter().all(|key| {
        value
            .get(key)
            .and_then(Value::as_u64)
            .is_some_and(|n| n <= i64::MAX as u64)
    }) && optional.iter().all(|key| {
        value
            .get(key)
            .is_none_or(|v| v.as_u64().is_some_and(|n| n <= i64::MAX as u64))
    })
}

pub(super) fn claude_usage(value: &Value) -> Option<Value> {
    let raw = value.get("usage")?;
    if !numbers(
        raw,
        &["input_tokens", "output_tokens"],
        &["cache_read_input_tokens", "cache_creation_input_tokens"],
    ) {
        return None;
    }
    let mut normalized = Operation::Messages.usage(value)?;
    let validated = crate::audit::validated_usage(&normalized)?;
    normalized
        .as_object_mut()?
        .insert("total_tokens".into(), validated.total.into());
    Some(normalized)
}

pub(super) fn usage(operation: Operation, value: &Value) -> bool {
    let Some(raw) = (match operation {
        Operation::GeminiGenerate | Operation::GeminiStream => value.get("usageMetadata"),
        _ => value.get("usage"),
    }) else {
        return false;
    };
    match operation {
        Operation::Responses => {
            fields(
                raw,
                &[
                    "input_tokens",
                    "output_tokens",
                    "total_tokens",
                    "input_tokens_details",
                    "output_tokens_details",
                ],
            ) && raw
                .get("input_tokens_details")
                .is_none_or(|v| numbers(v, &[], &["cached_tokens"]))
                && raw.get("output_tokens_details").is_none_or(|v| {
                    numbers(v, &[], &["reasoning_tokens"])
                        && v.get("reasoning_tokens")
                            .is_none_or(|n| n.as_u64() == Some(0))
                })
                && consistent(raw, "input_tokens", "output_tokens", "total_tokens")
                && raw
                    .pointer("/input_tokens_details/cached_tokens")
                    .and_then(Value::as_u64)
                    .is_none_or(|n| n <= raw["input_tokens"].as_u64().unwrap_or(0))
        }
        Operation::Messages => claude_usage(value).is_some(),
        Operation::GeminiGenerate | Operation::GeminiStream => {
            numbers(
                raw,
                &[
                    "promptTokenCount",
                    "candidatesTokenCount",
                    "totalTokenCount",
                ],
                &["cachedContentTokenCount"],
            ) && consistent(
                raw,
                "promptTokenCount",
                "candidatesTokenCount",
                "totalTokenCount",
            ) && raw
                .get("cachedContentTokenCount")
                .and_then(Value::as_u64)
                .is_none_or(|n| n <= raw["promptTokenCount"].as_u64().unwrap_or(0))
        }
        _ => false,
    }
}

fn consistent(value: &Value, input: &str, output: &str, total: &str) -> bool {
    let n = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_u64)
            .filter(|v| *v <= i64::MAX as u64)
    };
    n(input).zip(n(output)).and_then(|(a, b)| a.checked_add(b)) == n(total) && n(total).is_some()
}

pub fn eligible_reply(operation: Operation, value: &Value) -> bool {
    if operation == Operation::Chat {
        return super::eligible_reply(value);
    }
    if !usage(operation, value) {
        return false;
    }
    match operation {
        Operation::Responses => {
            fields(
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
            ) && valid_id(value.get("id"))
                && response_envelope(value)
                && value.get("status").and_then(Value::as_str) == Some("completed")
                && value.get("error").is_none_or(Value::is_null)
                && value.get("incomplete_details").is_none_or(Value::is_null)
                && value.get("store").is_none_or(|v| v == &Value::Bool(false))
                && value.get("previous_response_id").is_none_or(Value::is_null)
                && value
                    .get("tools")
                    .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
                && value
                    .get("output")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items.len() == 1
                            && items.iter().all(|item| {
                                fields(item, &["id", "type", "role", "status", "content"])
                                    && valid_id(item.get("id"))
                                    && item.get("type").and_then(Value::as_str) == Some("message")
                                    && item.get("role").and_then(Value::as_str) == Some("assistant")
                                    && item.get("status").and_then(Value::as_str)
                                        == Some("completed")
                                    && item.get("content").and_then(Value::as_array).is_some_and(
                                        |parts| {
                                            parts.len() == 1
                                                && parts.iter().all(|part| {
                                                    fields(part, &["type", "text", "annotations"])
                                                        && part.get("type").and_then(Value::as_str)
                                                            == Some("output_text")
                                                        && part
                                                            .get("text")
                                                            .is_some_and(Value::is_string)
                                                        && part.get("annotations").is_none_or(|v| {
                                                            v.as_array().is_some_and(Vec::is_empty)
                                                        })
                                                })
                                        },
                                    )
                            })
                    })
        }
        Operation::Messages => {
            fields(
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
            ) && valid_id(value.get("id"))
                && value.get("type").and_then(Value::as_str) == Some("message")
                && value.get("role").and_then(Value::as_str) == Some("assistant")
                && value.get("stop_reason").and_then(Value::as_str) == Some("end_turn")
                && value.get("stop_sequence").is_none_or(Value::is_null)
                && value
                    .get("content")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| {
                        !parts.is_empty()
                            && parts.iter().all(|part| {
                                fields(part, &["type", "text"])
                                    && part.get("type").and_then(Value::as_str) == Some("text")
                                    && part.get("text").is_some_and(Value::is_string)
                            })
                    })
        }
        Operation::GeminiGenerate | Operation::GeminiStream => {
            fields(
                value,
                &["responseId", "modelVersion", "candidates", "usageMetadata"],
            ) && value.get("responseId").is_none_or(|id| valid_id(Some(id)))
                && value
                    .get("candidates")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items.len() == 1
                            && items.iter().all(|item| {
                                fields(item, &["index", "content", "finishReason"])
                                    && item.get("finishReason").and_then(Value::as_str)
                                        == Some("STOP")
                                    && item.get("index").is_none_or(|v| v.as_u64() == Some(0))
                                    && item
                                        .pointer("/content/role")
                                        .is_none_or(|v| v.as_str() == Some("model"))
                                    && item.get("content").is_some_and(gemini_content)
                            })
                    })
        }
        _ => false,
    }
}

pub fn refresh_json(operation: Operation, value: &mut Value, request_id: &str) {
    match operation {
        Operation::Chat => {
            value["id"] = json!(format!("chatcmpl-{request_id}"));
            if let Some(details) = value
                .pointer_mut("/usage/prompt_tokens_details")
                .and_then(Value::as_object_mut)
            {
                details.insert("cached_tokens".into(), json!(0));
            }
        }
        Operation::Responses => {
            value["id"] = json!(format!("resp_sluice_{}", request_id.replace('-', "")));
            if let Some(items) = value.get_mut("output").and_then(Value::as_array_mut) {
                for (index, item) in items.iter_mut().enumerate() {
                    item["id"] = json!(format!("msg_{}_{}", request_id.replace('-', ""), index));
                }
            }
            if let Some(details) = value
                .pointer_mut("/usage/input_tokens_details")
                .and_then(Value::as_object_mut)
            {
                details.insert("cached_tokens".into(), json!(0));
            }
        }
        Operation::Messages => {
            value["id"] = json!(format!("msg_{}", request_id.replace('-', "")));
            if let Some(usage) = value.get_mut("usage").and_then(Value::as_object_mut) {
                let total = [
                    "input_tokens",
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                ]
                .iter()
                .filter_map(|key| usage.get(*key).and_then(Value::as_u64))
                .sum::<u64>();
                usage.insert("input_tokens".into(), json!(total));
                for key in ["cache_read_input_tokens", "cache_creation_input_tokens"] {
                    if usage.contains_key(key) {
                        usage.insert(key.into(), json!(0));
                    }
                }
            }
        }
        Operation::GeminiGenerate | Operation::GeminiStream => {
            if value.get("responseId").is_some() {
                value["responseId"] = json!(format!("sluice_{}", request_id.replace('-', "")));
            }
            if let Some(usage) = value
                .get_mut("usageMetadata")
                .and_then(Value::as_object_mut)
                && usage.contains_key("cachedContentTokenCount")
            {
                usage.insert("cachedContentTokenCount".into(), json!(0));
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_requires_stateless_text_and_reliable_usage() {
        let request = json!({"model":"m","store":false,"input":"hello"});
        assert!(eligible_request(Operation::Responses, &request));
        let mut stateful = request.clone();
        stateful["previous_response_id"] = json!("old");
        assert!(!eligible_request(Operation::Responses, &stateful));
        let mut reply = json!({"id":"resp_old","object":"response","status":"completed","output":[{"id":"item_old","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello","annotations":[]}]}],"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5,"input_tokens_details":{"cached_tokens":1}}});
        assert!(eligible_reply(Operation::Responses, &reply));
        refresh_json(Operation::Responses, &mut reply, "request-1");
        assert_ne!(reply["id"], "resp_old");
        assert_ne!(reply["output"][0]["id"], "item_old");
        assert_eq!(reply["usage"]["input_tokens_details"]["cached_tokens"], 0);
        reply["output"][0]["content"][0]["signature"] = json!("opaque");
        assert!(!eligible_reply(Operation::Responses, &reply));
    }

    #[test]
    fn sdk_text_blocks_are_eligible_but_cache_hints_are_not() {
        let response = json!({"model":"m","store":false,"input":[{"type":"message","role":"developer","content":[{"type":"input_text","text":"rules"}]},{"role":"user","content":[{"type":"input_text","text":"hello"}]}]});
        assert!(eligible_request(Operation::Responses, &response));
        let mut claude = json!({"model":"m","max_tokens":10,"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]});
        assert!(eligible_request(Operation::Messages, &claude));
        claude["messages"][0]["content"][0]["cache_control"] = json!({"type":"ephemeral"});
        assert!(!eligible_request(Operation::Messages, &claude));
        let gemini = json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}]});
        assert!(eligible_request(Operation::GeminiGenerate, &gemini));
    }

    #[test]
    fn claude_cache_counts_are_preserved_as_logical_input() {
        let mut reply = json!({"id":"msg_old","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2,"cache_read_input_tokens":4,"cache_creation_input_tokens":5}});
        assert!(eligible_reply(Operation::Messages, &reply));
        assert_eq!(claude_usage(&reply).unwrap()["total_tokens"], 14);
        refresh_json(Operation::Messages, &mut reply, "new");
        assert_eq!(reply["usage"]["input_tokens"], 12);
        assert_eq!(reply["usage"]["cache_read_input_tokens"], 0);
        assert_eq!(reply["usage"]["cache_creation_input_tokens"], 0);
        assert_eq!(
            Operation::Messages.usage(&reply).unwrap()["prompt_tokens"],
            12
        );
    }

    #[test]
    fn claude_cache_usage_rejects_missing_invalid_and_overflow() {
        for raw in [
            json!({"input_tokens": 3}),
            json!({"input_tokens": 3, "output_tokens": 2, "cache_read_input_tokens": "bad"}),
            json!({"input_tokens": i64::MAX, "output_tokens": 1}),
            json!({"input_tokens": i64::MAX, "output_tokens": 0, "cache_creation_input_tokens": 1}),
        ] {
            assert!(claude_usage(&json!({"type":"message","usage":raw})).is_none());
        }
    }

    #[test]
    fn gemini_rejects_grounding_and_preserves_prompt_total() {
        let mut reply = json!({"responseId":"old","candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2,"totalTokenCount":5,"cachedContentTokenCount":1}});
        assert!(eligible_reply(Operation::GeminiGenerate, &reply));
        refresh_json(Operation::GeminiGenerate, &mut reply, "new");
        assert_eq!(reply["usageMetadata"]["cachedContentTokenCount"], 0);
        assert_eq!(
            Operation::GeminiGenerate.usage(&reply).unwrap()["prompt_tokens"],
            3
        );
        reply["candidates"][0]["groundingMetadata"] = json!({});
        assert!(!eligible_reply(Operation::GeminiGenerate, &reply));
    }
}
