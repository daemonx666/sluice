mod chat_to_responses;
mod ir;
mod ir_chat;
mod ir_claude;
mod ir_gemini;
mod ir_reply;
mod public_stream;
mod responses_to_chat;
mod stream_to_chat;
mod stream_to_responses;

use crate::protocol::Operation;
use serde_json::Value;

pub struct Bridge {
    pub operation: Operation,
    pub body: Value,
}

impl Bridge {
    pub fn public_request(
        operation: Operation,
        target: crate::capabilities::Protocol,
        body: &Value,
        alias: &str,
        streaming: bool,
    ) -> Option<Self> {
        use crate::capabilities::Protocol;
        if streaming
            && operation == Operation::Messages
            && matches!(target, Protocol::ChatCompletions | Protocol::Responses)
        {
            return None;
        }
        if matches!(
            (operation, target),
            (Operation::Chat, Protocol::Responses)
                | (Operation::Responses, Protocol::ChatCompletions)
        ) {
            return Self::request(operation, body);
        }
        let mut source = body.clone();
        let request = match operation {
            Operation::Chat => ir_chat::decode(&source).ok()?,
            Operation::Responses if source.get("store").and_then(Value::as_bool) == Some(false) => {
                source["stream"] = Value::Bool(false);
                let mut chat = responses_to_chat::request(&source).ok()?;
                if source.get("instructions").is_some_and(|v| !v.is_null()) {
                    chat["messages"][0]["role"] = "system".into();
                }
                ir_chat::decode(&chat).ok()?
            }
            Operation::Messages => ir_claude::decode(&source).ok()?,
            Operation::GeminiGenerate | Operation::GeminiStream => {
                ir_gemini::decode(&source).ok()?
            }
            _ => return None,
        };
        let (operation, body) = match target {
            Protocol::ChatCompletions => (
                Operation::Chat,
                ir_chat::encode(&request, alias, streaming).ok()?,
            ),
            Protocol::Responses => {
                let mut chat = ir_chat::encode(&request, alias, false).ok()?;
                chat.as_object_mut()?.remove("stream_options");
                let mut response = chat_to_responses::request(&chat).ok()?;
                if streaming {
                    response["stream"] = Value::Bool(true);
                }
                (Operation::Responses, response)
            }
            Protocol::Messages => (
                Operation::Messages,
                ir_claude::encode(&request, alias, streaming).ok()?,
            ),
            Protocol::Gemini => (
                if streaming {
                    Operation::GeminiStream
                } else {
                    Operation::GeminiGenerate
                },
                ir_gemini::encode(&request).ok()?,
            ),
            _ => return None,
        };
        Some(Self { operation, body })
    }

    pub fn request(operation: Operation, body: &Value) -> Option<Self> {
        let streaming = body.get("stream").and_then(Value::as_bool) == Some(true);
        let mut copy = body.clone();
        if let Some(options) = copy.as_object_mut()?.remove("stream_options") {
            let fields = options.as_object()?;
            if operation != Operation::Chat
                || !streaming
                || fields.keys().any(|k| k != "include_usage")
            {
                return None;
            }
            fields.get("include_usage")?.as_bool()?;
        }
        if streaming {
            copy["stream"] = Value::Bool(false);
        }
        let (operation, mut body) = match operation {
            Operation::Chat => (
                Operation::Responses,
                chat_to_responses::request(&copy).ok()?,
            ),
            Operation::Responses if copy.get("store").and_then(Value::as_bool) == Some(false) => {
                (Operation::Chat, responses_to_chat::request(&copy).ok()?)
            }
            _ => return None,
        };
        if streaming {
            body["stream"] = Value::Bool(true);
            if operation == Operation::Chat {
                body["stream_options"] = serde_json::json!({"include_usage":true});
            }
        }
        Some(Self { operation, body })
    }

    pub fn reply(operation: Operation, body: &Value, alias: &str) -> Result<Value, ()> {
        match operation {
            Operation::Chat => chat_to_responses::reply(body, alias),
            Operation::Responses => responses_to_chat::reply(body, alias),
            _ => Err(()),
        }
    }

    pub fn public_reply(
        source: Operation,
        target: Operation,
        body: &Value,
        alias: &str,
        request: &Value,
    ) -> Result<Value, ()> {
        if target
            .usage(body)
            .and_then(|v| v.as_object().cloned())
            .is_some_and(|values| values.values().any(Value::is_null))
        {
            return Err(());
        }
        if matches!(
            (source, target),
            (Operation::Chat, Operation::Responses) | (Operation::Responses, Operation::Chat)
        ) {
            let mut reply = Self::reply(source, body, alias)?;
            if source == Operation::Responses {
                for key in ["tool_choice", "parallel_tool_calls", "tools"] {
                    if let Some(value) = request.get(key).filter(|v| !v.is_null()) {
                        reply[key] = value.clone();
                    }
                }
            }
            return Ok(reply);
        }
        let reply = if target == Operation::Responses {
            let chat = chat_to_responses::reply(body, alias)?;
            ir_reply::decode(Operation::Chat, &chat)?
        } else {
            ir_reply::decode(target, body)?
        };
        if source == Operation::Messages
            && reply.finish == ir::Finish::Stop
            && request
                .get("stop_sequences")
                .and_then(Value::as_array)
                .is_some_and(|v| !v.is_empty())
        {
            return Err(());
        }
        if source == Operation::Responses {
            let chat = ir_reply::encode(Operation::Chat, &reply, alias)?;
            let mut response = responses_to_chat::reply(&chat, alias)?;
            if let Some(value) = request.get("tool_choice").filter(|v| !v.is_null()) {
                response["tool_choice"] = value.clone();
            }
            if let Some(value) = request.get("parallel_tool_calls").filter(|v| !v.is_null()) {
                response["parallel_tool_calls"] = value.clone();
            }
            if let Some(value) = request.get("tools").filter(|v| !v.is_null()) {
                response["tools"] = value.clone();
            }
            Ok(response)
        } else {
            ir_reply::encode(source, &reply, alias)
        }
    }
}

pub struct BridgeStream {
    adapter: public_stream::PublicStream,
    output: Operation,
}

impl BridgeStream {
    pub fn new(operation: Operation, upstream: Operation, alias: String, request: Value) -> Self {
        Self {
            adapter: public_stream::PublicStream::new(upstream, operation, alias, request),
            output: operation,
        }
    }

    pub fn feed(&mut self, value: Option<&Value>) -> Result<Vec<Value>, ()> {
        self.adapter.feed(value)
    }
    pub fn output(&self) -> Operation {
        self.output
    }
    pub fn terminal_usage(&self, value: Option<&Value>) -> Option<Value> {
        self.adapter.terminal_usage(value)
    }
    pub fn completed_terminal_usage(&self) -> Option<Value> {
        self.adapter.completed_terminal_usage()
    }
    pub fn authoritative_usage(&self) -> Option<Value> {
        self.adapter.authoritative_usage()
    }
}

#[cfg(test)]
mod public_tests {
    use super::*;
    use crate::capabilities::Protocol;
    use serde_json::json;

    #[test]
    fn explicit_destination_and_claude_maximum_are_enforced() {
        let mut chat = json!({"model":"alias","messages":[{"role":"user","content":"hello"}]});
        assert!(
            Bridge::public_request(Operation::Chat, Protocol::Messages, &chat, "alias", false)
                .is_none()
        );
        chat["max_completion_tokens"] = json!(64);
        let claude =
            Bridge::public_request(Operation::Chat, Protocol::Messages, &chat, "alias", false)
                .unwrap();
        assert_eq!(claude.operation, Operation::Messages);
        assert_eq!(claude.body["max_tokens"], 64);
        let gemini =
            Bridge::public_request(Operation::Chat, Protocol::Gemini, &chat, "alias", true)
                .unwrap();
        assert_eq!(gemini.operation, Operation::GeminiStream);
        assert!(gemini.body.get("stream").is_none());
    }

    #[test]
    fn gemini_missing_ids_are_stable_only_for_unambiguous_results() {
        let mut source = json!({"contents":[{"role":"model","parts":[{"functionCall":{"name":"f","args":{}}}]},{"role":"user","parts":[{"functionResponse":{"name":"f","response":{"result":"ok"}}}]}]});
        let first = ir_gemini::decode(&source).unwrap();
        assert_eq!(first, ir_gemini::decode(&source).unwrap());
        source["contents"][0]["parts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"functionCall":{"name":"f","args":{}}}));
        assert!(ir_gemini::decode(&source).is_err());
        source["contents"][0]["parts"][0]["thoughtSignature"] = json!("signed");
        assert!(ir_gemini::decode(&source).is_err());
    }

    #[test]
    fn tool_results_must_complete_the_same_claude_group() {
        let body = json!({"model":"alias","max_tokens":64,"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"one","name":"f","input":{}},{"type":"tool_use","id":"two","name":"f","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"one","content":"ok"}]}]});
        assert!(ir_claude::decode(&body).is_err());
    }

    #[test]
    fn stream_rejects_invalid_arguments_without_success() {
        let mut stream = BridgeStream::new(
            Operation::GeminiStream,
            Operation::Chat,
            "alias".into(),
            json!({}),
        );
        let first = json!({"id":"up","created":1,"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"one","type":"function","function":{"name":"f","arguments":"[]"}}]},"finish_reason":null}]});
        assert!(stream.feed(Some(&first)).unwrap().is_empty());
        let finish = json!({"id":"up","created":1,"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]});
        assert!(stream.feed(Some(&finish)).unwrap().is_empty());
        assert!(stream.feed(None).is_err());
    }

    #[test]
    fn claude_stream_requires_real_initial_usage() {
        let mut stream = BridgeStream::new(
            Operation::Messages,
            Operation::GeminiStream,
            "alias".into(),
            json!({}),
        );
        let first = json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"hello"}]}}]});
        assert!(stream.feed(Some(&first)).is_err());
    }

    #[test]
    fn claude_terminal_requires_message_start() {
        let mut stream = BridgeStream::new(
            Operation::Chat,
            Operation::Messages,
            "alias".into(),
            json!({}),
        );
        let delta = json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":0}});
        assert!(stream.feed(Some(&delta)).is_err());
        assert!(stream.feed(Some(&json!({"type":"message_stop"}))).is_err());
        let mut valid = BridgeStream::new(
            Operation::Chat,
            Operation::Messages,
            "alias".into(),
            json!({}),
        );
        let start = json!({"type":"message_start","message":{"id":"msg","type":"message","role":"assistant","content":[],"usage":{"input_tokens":1,"output_tokens":0}}});
        assert!(valid.feed(Some(&start)).unwrap().is_empty());
        assert!(valid.feed(Some(&delta)).unwrap().is_empty());
        assert!(valid.feed(Some(&json!({"type":"message_stop"}))).is_ok());
    }

    #[test]
    fn response_failed_usage_requires_matching_started_response() {
        let mut stream = BridgeStream::new(
            Operation::Chat,
            Operation::Responses,
            "alias".into(),
            json!({}),
        );
        let failed = |id| json!({"type":"response.failed","response":{"id":id,"status":"failed","error":{"code":"failed","message":"failed"},"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}});
        assert!(stream.terminal_usage(Some(&failed("r"))).is_none());
        let start = json!({"type":"response.created","response":{"id":"r","created_at":1,"status":"in_progress","output":[]}});
        stream.feed(Some(&start)).unwrap();
        assert!(stream.terminal_usage(Some(&failed("other"))).is_none());
        let usage = stream.terminal_usage(Some(&failed("r"))).unwrap();
        assert_eq!(usage["prompt_tokens"], 3);
        assert_eq!(usage["completion_tokens"], 2);
    }

    #[test]
    fn chat_failed_conversion_proves_usage_only_after_valid_done() {
        let mut stream = BridgeStream::new(
            Operation::Responses,
            Operation::Chat,
            "alias".into(),
            json!({}),
        );
        let start = json!({"id":"chat","created":1,"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]});
        let finish = json!({"id":"chat","created":1,"choices":[{"index":0,"delta":{},"finish_reason":"content_filter"}]});
        let usage = json!({"id":"chat","created":1,"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}});
        stream.feed(Some(&start)).unwrap();
        stream.feed(Some(&finish)).unwrap();
        stream.feed(Some(&usage)).unwrap();
        assert!(stream.completed_terminal_usage().is_none());
        assert!(stream.feed(None).is_err());
        assert_eq!(
            stream.completed_terminal_usage().unwrap()["prompt_tokens"],
            3
        );

        let mut invalid = BridgeStream::new(
            Operation::Responses,
            Operation::Chat,
            "alias".into(),
            json!({}),
        );
        invalid.feed(Some(&start)).unwrap();
        invalid.feed(Some(&finish)).unwrap();
        let mut bad = usage;
        bad["id"] = json!("other");
        assert!(invalid.feed(Some(&bad)).is_err());
        assert!(invalid.completed_terminal_usage().is_none());
    }

    #[test]
    fn claude_complete_stream_proves_cumulative_start_and_delta_usage() {
        let mut stream = BridgeStream::new(
            Operation::Responses,
            Operation::Messages,
            "alias".into(),
            json!({}),
        );
        let start = json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","content":[],"usage":{"input_tokens":3,"output_tokens":0,"cache_read_input_tokens":1}}});
        let delta = json!({"type":"message_delta","delta":{"stop_reason":"refusal","stop_sequence":null},"usage":{"output_tokens":2}});
        stream.feed(Some(&start)).unwrap();
        stream.feed(Some(&delta)).unwrap();
        assert!(stream.completed_terminal_usage().is_none());
        assert!(stream.feed(Some(&json!({"type":"message_stop"}))).is_err());
        let usage = stream.completed_terminal_usage().unwrap();
        assert_eq!(usage["prompt_tokens"], 4);
        assert_eq!(usage["completion_tokens"], 2);
        assert_eq!(usage["cached_input_tokens"], 1);
    }

    #[test]
    fn claude_ignores_spoofed_usage_and_merges_authoritative_updates() {
        let mut stream = BridgeStream::new(
            Operation::Responses,
            Operation::Messages,
            "alias".into(),
            json!({}),
        );
        let start = json!({"type":"message_start","usage":{"input_tokens":999},"message":{"id":"m","type":"message","role":"assistant","content":[],"usage":{"input_tokens":3,"output_tokens":0,"cache_read_input_tokens":1}}});
        let fake = json!({"input_tokens":999,"output_tokens":0,"cache_read_input_tokens":"bad","server_tool_use":{"x":1}});
        stream.feed(Some(&start)).unwrap();
        stream
            .feed(Some(&json!({"type":"ping","usage":fake})))
            .unwrap();
        stream.feed(Some(&json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""},"usage":fake}))).unwrap();
        stream.feed(Some(&json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"x"},"usage":fake}))).unwrap();
        stream
            .feed(Some(
                &json!({"type":"content_block_stop","index":0,"usage":fake}),
            ))
            .unwrap();
        stream.feed(Some(&json!({"type":"message_delta","delta":{"stop_reason":"refusal","stop_sequence":null},"usage":{"input_tokens":5,"output_tokens":2,"cache_read_input_tokens":2,"cache_creation_input_tokens":1}}))).unwrap();
        assert!(
            stream
                .feed(Some(&json!({"type":"message_stop","usage":fake})))
                .is_err()
        );
        let usage = stream.completed_terminal_usage().unwrap();
        assert_eq!(usage["prompt_tokens"], 8);
        assert_eq!(usage["completion_tokens"], 2);
        assert_eq!(usage["cached_input_tokens"], 2);
        assert_eq!(usage["cache_write_input_tokens"], 1);
    }

    #[test]
    fn claude_terminal_delta_requires_its_own_final_output_count() {
        let start = json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","content":[],"usage":{"input_tokens":3,"output_tokens":0}}});
        for reason in ["end_turn", "refusal"] {
            for usage in [
                None,
                Some(json!({})),
                Some(json!({"output_tokens":null})),
                Some(json!({"output_tokens":-1})),
                Some(json!({"output_tokens":"2"})),
                Some(json!({"output_tokens":9223372036854775808_u64})),
            ] {
                let mut stream = BridgeStream::new(
                    Operation::Chat,
                    Operation::Messages,
                    "alias".into(),
                    json!({}),
                );
                stream.feed(Some(&start)).unwrap();
                let mut delta = json!({"type":"message_delta","delta":{"stop_reason":reason,"stop_sequence":null}});
                if let Some(usage) = usage {
                    delta["usage"] = usage;
                }
                assert!(stream.feed(Some(&delta)).is_err());
                assert!(stream.feed(Some(&json!({"type":"message_stop"}))).is_err());
                assert!(stream.completed_terminal_usage().is_none());
            }
        }
        let mut valid = BridgeStream::new(
            Operation::Chat,
            Operation::Messages,
            "alias".into(),
            json!({}),
        );
        valid.feed(Some(&start)).unwrap();
        let delta = json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":0}});
        valid.feed(Some(&delta)).unwrap();
        assert!(valid.feed(Some(&json!({"type":"message_stop"}))).is_ok());
        assert_eq!(
            valid.completed_terminal_usage().unwrap()["completion_tokens"],
            0
        );
    }

    #[test]
    fn gemini_stream_rejects_bad_or_changing_response_ids() {
        let start = json!({"responseId":"a","candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"x"}]}}]});
        let bad = json!({"responseId":"b","candidates":[{"index":0,"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}});
        let mut stream = BridgeStream::new(
            Operation::Chat,
            Operation::GeminiStream,
            "alias".into(),
            json!({}),
        );
        stream.feed(Some(&start)).unwrap();
        assert!(stream.feed(Some(&bad)).is_err());
        assert!(stream.completed_terminal_usage().is_none());
        let mut invalid = BridgeStream::new(
            Operation::Chat,
            Operation::GeminiStream,
            "alias".into(),
            json!({}),
        );
        assert!(
            invalid
                .feed(Some(&json!({"responseId":123,"candidates":[]})))
                .is_err()
        );
        let mut unidentified = BridgeStream::new(
            Operation::Chat,
            Operation::GeminiStream,
            "alias".into(),
            json!({}),
        );
        let end = json!({"candidates":[{"index":0,"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}});
        unidentified.feed(Some(&end)).unwrap();
        unidentified.feed(None).unwrap();
        assert!(unidentified.completed_terminal_usage().is_none());
    }
}
