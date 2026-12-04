use serde_json::{Value, json};
use std::io::{self, Write};

const MAX_BYTES: usize = 1024 * 1024;
const MAX_ITEMS: usize = 64;

struct SizeCounter {
    bytes: usize,
    limit: usize,
}

impl Write for SizeCounter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(data.len())
            .filter(|n| *n <= self.limit)
            .ok_or_else(|| io::Error::other("stream state limit"))?;
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Item {
    id: String,
    kind: Kind,
}

enum Kind {
    Text(String),
    Tool {
        index: usize,
        call_id: String,
        name: String,
        arguments: String,
        announced: bool,
    },
}

pub(super) struct ToResponses {
    alias: String,
    id: String,
    source_id: Option<String>,
    created: u64,
    sequence: u64,
    bytes: usize,
    items: Vec<Item>,
    finish: Option<String>,
    usage: Value,
    done: bool,
}

impl ToResponses {
    pub(super) fn new(alias: String) -> Self {
        let id = format!("resp_sluice_ephemeral_{}", uuid::Uuid::new_v4().simple());
        let bytes = alias.len().saturating_add(id.len());
        Self {
            alias,
            id,
            source_id: None,
            created: 0,
            sequence: 0,
            bytes,
            items: Vec::new(),
            finish: None,
            usage: Value::Null,
            done: false,
        }
    }

    fn account(&mut self, bytes: usize) -> Result<(), ()> {
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .filter(|n| *n <= MAX_BYTES)
            .ok_or(())?;
        Ok(())
    }

    fn event(&mut self, kind: &str, mut body: Value) -> Value {
        body["type"] = json!(kind);
        body["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
        body
    }

    fn response(&self, status: &str, output: Vec<Value>) -> Value {
        json!({"id":self.id,"object":"response","created_at":self.created,"model":self.alias,"status":status,"error":null,"incomplete_details":if status == "incomplete" {json!({"reason":"max_output_tokens"})} else {Value::Null},"output":output,"usage":self.usage,"store":false,"parallel_tool_calls":true,"tool_choice":"auto","tools":[],"text":{"format":{"type":"text"}}})
    }

    pub(super) fn feed(&mut self, event: Option<&Value>) -> Result<Vec<Value>, ()> {
        if self.done {
            return Err(());
        }
        let mut events = Vec::new();
        let Some(chunk) = event else {
            let finish = self.finish.clone().ok_or(())?;
            let calls = self
                .items
                .iter()
                .any(|i| matches!(i.kind, Kind::Tool { .. }));
            if (finish == "tool_calls") != calls {
                return Err(());
            }
            let status = if finish == "length" {
                "incomplete"
            } else {
                "completed"
            };
            let mut output = Vec::new();
            for index in 0..self.items.len() {
                let item = &self.items[index];
                let id = item.id.clone();
                let (kind, a, b, c) = match &item.kind {
                    Kind::Text(text) => (0, text.clone(), String::new(), String::new()),
                    Kind::Tool {
                        call_id,
                        name,
                        arguments,
                        announced,
                        ..
                    } => {
                        if !announced {
                            return Err(());
                        }
                        (1, call_id.clone(), name.clone(), arguments.clone())
                    }
                };
                if kind == 0 {
                    let part =
                        json!({"type":"output_text","text":a,"annotations":[],"logprobs":[]});
                    events.push(self.event("response.output_text.done", json!({"item_id":id,"output_index":index,"content_index":0,"text":a,"logprobs":[]})));
                    events.push(self.event(
                        "response.content_part.done",
                        json!({"item_id":id,"output_index":index,"content_index":0,"part":part}),
                    ));
                    let value = json!({"id":id,"type":"message","role":"assistant","status":status,"content":[part]});
                    events.push(self.event(
                        "response.output_item.done",
                        json!({"output_index":index,"item":value}),
                    ));
                    output.push(value);
                } else {
                    events.push(self.event(
                        "response.function_call_arguments.done",
                        json!({"item_id":id,"output_index":index,"arguments":c,"name":b}),
                    ));
                    let value = json!({"id":id,"type":"function_call","status":"completed","call_id":a,"name":b,"arguments":c});
                    events.push(self.event(
                        "response.output_item.done",
                        json!({"output_index":index,"item":value}),
                    ));
                    output.push(value);
                }
            }
            let response = self.response(status, output);
            events.push(self.event(
                if status == "completed" {
                    "response.completed"
                } else {
                    "response.incomplete"
                },
                json!({"response":response}),
            ));
            self.done = true;
            return Ok(events);
        };
        let mut counter = SizeCounter {
            bytes: 0,
            limit: MAX_BYTES.checked_sub(self.bytes).ok_or(())?,
        };
        serde_json::to_writer(&mut counter, chunk).map_err(|_| ())?;
        self.account(counter.bytes)?;
        let id = chunk
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or(())?;
        let created = chunk.get("created").and_then(Value::as_u64).ok_or(())?;
        if self.source_id.is_none() {
            self.source_id = Some(id.to_owned());
            self.created = created;
            let response = self.response("in_progress", vec![]);
            events.push(self.event("response.created", json!({"response":response})));
            events.push(self.event("response.in_progress", json!({"response":response})));
        } else if self.source_id.as_deref() != Some(id) || self.created != created {
            return Err(());
        }
        if let Some(usage) = chunk.get("usage").filter(|v| !v.is_null()) {
            if !self.usage.is_null() {
                return Err(());
            }
            self.usage = json!({
                "input_tokens":usage.get("prompt_tokens").and_then(Value::as_u64).ok_or(())?,
                "output_tokens":usage.get("completion_tokens").and_then(Value::as_u64).ok_or(())?,
                "total_tokens":usage.get("total_tokens").and_then(Value::as_u64).ok_or(())?
            });
            if let Some(tokens) = usage
                .pointer("/prompt_tokens_details/cached_tokens")
                .and_then(Value::as_u64)
            {
                self.usage["input_tokens_details"] = json!({"cached_tokens":tokens});
            }
            if let Some(tokens) = usage
                .pointer("/completion_tokens_details/reasoning_tokens")
                .and_then(Value::as_u64)
            {
                self.usage["output_tokens_details"] = json!({"reasoning_tokens":tokens});
            }
        }
        let choices = chunk.get("choices").and_then(Value::as_array).ok_or(())?;
        if choices.is_empty() {
            return Ok(events);
        }
        if choices.len() != 1 || self.finish.is_some() {
            return Err(());
        }
        let choice = &choices[0];
        if choice.get("index").and_then(Value::as_u64) != Some(0)
            || choice.get("logprobs").is_some_and(|v| !v.is_null())
        {
            return Err(());
        }
        let delta = choice.get("delta").and_then(Value::as_object).ok_or(())?;
        if delta
            .keys()
            .any(|k| !matches!(k.as_str(), "role" | "content" | "tool_calls"))
            || delta
                .get("role")
                .is_some_and(|v| !v.is_null() && v != "assistant")
        {
            return Err(());
        }
        if let Some(value) = delta.get("content").filter(|v| !v.is_null()) {
            let text = value.as_str().ok_or(())?;
            let index = match self
                .items
                .iter()
                .position(|i| matches!(i.kind, Kind::Text(_)))
            {
                Some(index) => index,
                None => {
                    if self.items.len() >= MAX_ITEMS
                        || self.items.iter().any(|i| {
                            matches!(
                                i.kind,
                                Kind::Tool {
                                    announced: false,
                                    ..
                                }
                            )
                        })
                    {
                        return Err(());
                    }
                    let index = self.items.len();
                    let id = format!("msg_sluice_{}", uuid::Uuid::new_v4().simple());
                    self.account(id.len())?;
                    self.items.push(Item {
                        id: id.clone(),
                        kind: Kind::Text(String::new()),
                    });
                    events.push(self.event("response.output_item.added", json!({"output_index":index,"item":{"id":id,"type":"message","role":"assistant","status":"in_progress","content":[]}})));
                    events.push(self.event("response.content_part.added", json!({"item_id":id,"output_index":index,"content_index":0,"part":{"type":"output_text","text":"","annotations":[],"logprobs":[]}})));
                    index
                }
            };
            let item = &mut self.items[index];
            let Kind::Text(acc) = &mut item.kind else {
                return Err(());
            };
            acc.push_str(text);
            let id = item.id.clone();
            events.push(self.event("response.output_text.delta", json!({"item_id":id,"output_index":index,"content_index":0,"delta":text,"logprobs":[]})));
        }
        if let Some(calls) = delta.get("tool_calls").filter(|v| !v.is_null()) {
            for call in calls.as_array().ok_or(())? {
                let obj = call.as_object().ok_or(())?;
                if obj
                    .keys()
                    .any(|k| !matches!(k.as_str(), "index" | "id" | "type" | "function"))
                    || call
                        .get("type")
                        .is_some_and(|v| !v.is_null() && v != "function")
                {
                    return Err(());
                }
                let tool_index = call
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(())?;
                let index =
                    match self.items.iter().position(
                        |i| matches!(&i.kind, Kind::Tool {index, ..} if *index == tool_index),
                    ) {
                        Some(index) => index,
                        None => {
                            if self.items.len() >= MAX_ITEMS
                                || self.items.iter().any(|i| {
                                    matches!(
                                        i.kind,
                                        Kind::Tool {
                                            announced: false,
                                            ..
                                        }
                                    )
                                })
                            {
                                return Err(());
                            }
                            let index = self.items.len();
                            let id = format!("fc_sluice_{}", uuid::Uuid::new_v4().simple());
                            self.account(id.len())?;
                            self.items.push(Item {
                                id,
                                kind: Kind::Tool {
                                    index: tool_index,
                                    call_id: String::new(),
                                    name: String::new(),
                                    arguments: String::new(),
                                    announced: false,
                                },
                            });
                            index
                        }
                    };
                let item = &mut self.items[index];
                let Kind::Tool {
                    call_id,
                    name,
                    arguments,
                    announced,
                    ..
                } = &mut item.kind
                else {
                    return Err(());
                };
                if let Some(v) = call.get("id").filter(|v| !v.is_null()) {
                    let value = v.as_str().ok_or(())?;
                    if !call_id.is_empty() && call_id != value {
                        return Err(());
                    }
                    *call_id = value.to_owned();
                }
                let mut delta_args = None;
                if let Some(function) = call.get("function").filter(|v| !v.is_null()) {
                    let function = function.as_object().ok_or(())?;
                    if function
                        .keys()
                        .any(|k| !matches!(k.as_str(), "name" | "arguments"))
                    {
                        return Err(());
                    }
                    if let Some(v) = function.get("name").filter(|v| !v.is_null()) {
                        if *announced {
                            return Err(());
                        }
                        name.push_str(v.as_str().ok_or(())?);
                    }
                    if let Some(v) = function.get("arguments").filter(|v| !v.is_null()) {
                        delta_args = Some(v.as_str().ok_or(())?);
                    }
                }
                let mut added = None;
                if delta_args.is_some() && !*announced {
                    if call_id.is_empty() || name.is_empty() {
                        return Err(());
                    }
                    *announced = true;
                    added = Some(
                        json!({"id":item.id,"type":"function_call","status":"in_progress","call_id":call_id,"name":name,"arguments":""}),
                    );
                }
                if let Some(part) = delta_args {
                    arguments.push_str(part);
                }
                let item_id = item.id.clone();
                if let Some(added) = added {
                    events.push(self.event(
                        "response.output_item.added",
                        json!({"output_index":index,"item":added}),
                    ));
                }
                if let Some(part) = delta_args {
                    events.push(self.event(
                        "response.function_call_arguments.delta",
                        json!({"item_id":item_id,"output_index":index,"delta":part}),
                    ));
                }
            }
        }
        if let Some(reason) = choice.get("finish_reason").filter(|v| !v.is_null()) {
            let reason = reason.as_str().ok_or(())?;
            if !matches!(reason, "stop" | "length" | "tool_calls") {
                return Err(());
            }
            self.finish = Some(reason.into());
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(delta: Value, finish: Value) -> Value {
        json!({"id":"chat-1","created":1,"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    }

    #[test]
    fn text_completes_only_after_done() {
        let mut stream = ToResponses::new("alias".into());
        let first = stream
            .feed(Some(&chunk(
                json!({"role":"assistant","content":"hi"}),
                Value::Null,
            )))
            .unwrap();
        assert!(
            first
                .iter()
                .any(|e| e["type"] == "response.output_text.delta")
        );
        let finish = stream.feed(Some(&chunk(json!({}), json!("stop")))).unwrap();
        assert!(!finish.iter().any(|e| e["type"] == "response.completed"));
        let end = stream.feed(None).unwrap();
        assert_eq!(
            end.last().unwrap()["response"]["output"][0]["content"][0]["text"],
            "hi"
        );
    }

    #[test]
    fn split_function_name_and_arguments_keep_identity() {
        let mut stream = ToResponses::new("alias".into());
        stream.feed(Some(&chunk(json!({"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"look"}}]}), Value::Null))).unwrap();
        let events = stream
            .feed(Some(&chunk(
                json!({"tool_calls":[{"index":0,"function":{"name":"up","arguments":"{}"}}]}),
                Value::Null,
            )))
            .unwrap();
        assert_eq!(events[0]["item"]["name"], "lookup");
        stream
            .feed(Some(&chunk(json!({}), json!("tool_calls"))))
            .unwrap();
        let end = stream.feed(None).unwrap();
        assert_eq!(end.last().unwrap()["response"]["output"][0]["call_id"], "c");
        assert!(ToResponses::new("alias".into()).feed(None).is_err());
    }

    #[test]
    fn oversized_metadata_is_rejected_before_storing_source_id() {
        let mut stream = ToResponses::new("alias".into());
        let chunk = json!({"id":"x".repeat(MAX_BYTES + 1),"created":1,"choices":[]});
        assert!(stream.feed(Some(&chunk)).is_err());
        assert!(stream.source_id.is_none());
    }
}
