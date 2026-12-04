use serde_json::{Value, json};
use std::collections::BTreeMap;

const MAX_ITEMS: usize = 128;
const MAX_TEXT: usize = 1024 * 1024;

enum Item {
    Message {
        id: String,
        text: String,
        part_started: bool,
        text_done: bool,
        part_done: bool,
        done: bool,
    },
    Function {
        id: String,
        call_id: String,
        name: String,
        arguments: String,
        index: usize,
        args_done: bool,
        done: bool,
    },
}

pub(super) struct ToChat {
    alias: String,
    include_usage: bool,
    id: Option<String>,
    created: u64,
    items: BTreeMap<u64, Item>,
    total: usize,
    finished: bool,
}

fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str, ()> {
    v.get(key).and_then(Value::as_str).ok_or(())
}
fn index(v: &Value) -> Result<u64, ()> {
    v.get("output_index").and_then(Value::as_u64).ok_or(())
}
fn nonempty(s: &str) -> Result<&str, ()> {
    (!s.is_empty()).then_some(s).ok_or(())
}

impl ToChat {
    pub(super) fn new(alias: String, include_usage: bool) -> Self {
        let total = alias.len();
        Self {
            alias,
            include_usage,
            id: None,
            created: 0,
            items: BTreeMap::new(),
            total,
            finished: false,
        }
    }

    fn account(&mut self, bytes: usize) -> Result<(), ()> {
        self.total = self
            .total
            .checked_add(bytes)
            .filter(|n| *n <= MAX_TEXT)
            .ok_or(())?;
        Ok(())
    }

    fn chunk(&self, delta: Value, finish: Option<&str>) -> Result<Value, ()> {
        Ok(
            json!({"id":self.id.as_ref().ok_or(())?,"object":"chat.completion.chunk","created":self.created,
            "model":self.alias,"choices":[{"index":0,"delta":delta,"finish_reason":finish,"logprobs":null}]}),
        )
    }

    pub(super) fn feed(&mut self, event: &Value) -> Result<Vec<Value>, ()> {
        if self.finished {
            return Err(());
        }
        let kind = string(event, "type")?;
        if kind == "response.created" {
            if self.id.is_some() {
                return Err(());
            }
            let response = event.get("response").ok_or(())?;
            let id = nonempty(string(response, "id")?)?;
            self.account(id.len())?;
            self.id = Some(id.to_owned());
            self.created = response
                .get("created_at")
                .and_then(Value::as_u64)
                .ok_or(())?;
            return Ok(vec![
                self.chunk(json!({"role":"assistant","content":""}), None)?,
            ]);
        }
        if self.id.is_none() {
            return Err(());
        }
        match kind {
            "response.in_progress" => {
                let r = event.get("response").ok_or(())?;
                if string(r, "id")? != self.id.as_deref().ok_or(())? {
                    return Err(());
                }
                Ok(vec![])
            }
            "response.output_item.added" => {
                let n = index(event)?;
                if self.items.len() >= MAX_ITEMS
                    || self.items.contains_key(&n)
                    || n != self.items.len() as u64
                {
                    return Err(());
                }
                let item = event.get("item").ok_or(())?;
                let id = nonempty(string(item, "id")?)?;
                self.account(id.len())?;
                let delta = match string(item, "type")? {
                    "message" => {
                        if string(item, "role")? != "assistant"
                            || self
                                .items
                                .values()
                                .any(|i| matches!(i, Item::Message { .. }))
                        {
                            return Err(());
                        }
                        if item
                            .get("content")
                            .and_then(Value::as_array)
                            .is_none_or(|a| !a.is_empty())
                        {
                            return Err(());
                        }
                        self.items.insert(
                            n,
                            Item::Message {
                                id: id.to_owned(),
                                text: String::new(),
                                part_started: false,
                                text_done: false,
                                part_done: false,
                                done: false,
                            },
                        );
                        None
                    }
                    "function_call" => {
                        let call_id = nonempty(string(item, "call_id")?)?;
                        let name = nonempty(string(item, "name")?)?;
                        self.account(call_id.len().checked_add(name.len()).ok_or(())?)?;
                        if !string(item, "arguments")?.is_empty() || self.items.values().any(|i| matches!(i, Item::Function { call_id: other, .. } if other.as_str() == call_id)) { return Err(()); }
                        let i = self
                            .items
                            .values()
                            .filter(|i| matches!(i, Item::Function { .. }))
                            .count();
                        self.items.insert(
                            n,
                            Item::Function {
                                id: id.to_owned(),
                                call_id: call_id.to_owned(),
                                name: name.to_owned(),
                                arguments: String::new(),
                                index: i,
                                args_done: false,
                                done: false,
                            },
                        );
                        Some(
                            json!({"tool_calls":[{"index":i,"id":call_id,"type":"function","function":{"name":name,"arguments":""}}]}),
                        )
                    }
                    _ => return Err(()),
                };
                delta.map_or(Ok(vec![]), |d| Ok(vec![self.chunk(d, None)?]))
            }
            "response.content_part.added" => {
                let item = self.items.get_mut(&index(event)?).ok_or(())?;
                if event.get("content_index").and_then(Value::as_u64) != Some(0) {
                    return Err(());
                }
                match item {
                    Item::Message {
                        id,
                        part_started,
                        done,
                        ..
                    } if !*part_started
                        && !*done
                        && event.get("item_id").and_then(Value::as_str) == Some(id.as_str()) =>
                    {
                        let part = event.get("part").ok_or(())?;
                        if string(part, "type")? != "output_text"
                            || !string(part, "text")?.is_empty()
                            || part
                                .get("annotations")
                                .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
                        {
                            return Err(());
                        }
                        *part_started = true;
                        Ok(vec![])
                    }
                    _ => Err(()),
                }
            }
            "response.output_text.delta" => {
                let delta = string(event, "delta")?;
                if event.get("content_index").and_then(Value::as_u64) != Some(0) {
                    return Err(());
                }
                self.total = self
                    .total
                    .checked_add(delta.len())
                    .filter(|v| *v <= MAX_TEXT)
                    .ok_or(())?;
                match self.items.get_mut(&index(event)?).ok_or(())? {
                    Item::Message {
                        id,
                        text,
                        part_started: true,
                        text_done: false,
                        done: false,
                        ..
                    } if event.get("item_id").and_then(Value::as_str) == Some(id.as_str()) => {
                        text.push_str(delta)
                    }
                    _ => return Err(()),
                }
                Ok(vec![self.chunk(json!({"content":delta}), None)?])
            }
            "response.output_text.done" => {
                if event.get("content_index").and_then(Value::as_u64) != Some(0) {
                    return Err(());
                }
                match self.items.get_mut(&index(event)?).ok_or(())? {
                    Item::Message {
                        id,
                        text,
                        part_started: true,
                        text_done,
                        done: false,
                        ..
                    } if !*text_done
                        && event.get("item_id").and_then(Value::as_str) == Some(id.as_str())
                        && string(event, "text")? == text.as_str() =>
                    {
                        *text_done = true;
                        Ok(vec![])
                    }
                    _ => Err(()),
                }
            }
            "response.content_part.done" => {
                if event.get("content_index").and_then(Value::as_u64) != Some(0) {
                    return Err(());
                }
                match self.items.get_mut(&index(event)?).ok_or(())? {
                    Item::Message {
                        id,
                        text,
                        text_done: true,
                        part_done,
                        done: false,
                        ..
                    } if !*part_done
                        && event.get("item_id").and_then(Value::as_str) == Some(id.as_str()) =>
                    {
                        let p = event.get("part").ok_or(())?;
                        if string(p, "type")? != "output_text"
                            || string(p, "text")? != text
                            || p.get("annotations")
                                .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
                        {
                            return Err(());
                        }
                        *part_done = true;
                        Ok(vec![])
                    }
                    _ => Err(()),
                }
            }
            "response.function_call_arguments.delta" => {
                let delta = string(event, "delta")?;
                self.total = self
                    .total
                    .checked_add(delta.len())
                    .filter(|v| *v <= MAX_TEXT)
                    .ok_or(())?;
                let i = match self.items.get_mut(&index(event)?).ok_or(())? {
                    Item::Function {
                        id,
                        arguments,
                        index,
                        args_done: false,
                        done: false,
                        ..
                    } if event.get("item_id").and_then(Value::as_str) == Some(id.as_str()) => {
                        arguments.push_str(delta);
                        *index
                    }
                    _ => return Err(()),
                };
                Ok(vec![self.chunk(
                    json!({"tool_calls":[{"index":i,"function":{"arguments":delta}}]}),
                    None,
                )?])
            }
            "response.function_call_arguments.done" => {
                match self.items.get_mut(&index(event)?).ok_or(())? {
                    Item::Function {
                        id,
                        arguments,
                        args_done,
                        done: false,
                        ..
                    } if !*args_done
                        && event.get("item_id").and_then(Value::as_str) == Some(id.as_str())
                        && string(event, "arguments")? == arguments.as_str() =>
                    {
                        *args_done = true;
                        Ok(vec![])
                    }
                    _ => Err(()),
                }
            }
            "response.output_item.done" => {
                let value = event.get("item").ok_or(())?;
                match self.items.get_mut(&index(event)?).ok_or(())? {
                    Item::Message {
                        id,
                        part_done: true,
                        done,
                        ..
                    } if !*done
                        && string(value, "id")? == id.as_str()
                        && string(value, "type")? == "message" =>
                    {
                        *done = true
                    }
                    Item::Function {
                        id,
                        call_id,
                        name,
                        arguments,
                        args_done: true,
                        done,
                        ..
                    } if !*done
                        && string(value, "id")? == id.as_str()
                        && string(value, "type")? == "function_call"
                        && string(value, "call_id")? == call_id.as_str()
                        && string(value, "name")? == name.as_str()
                        && string(value, "arguments")? == arguments.as_str() =>
                    {
                        *done = true
                    }
                    _ => return Err(()),
                }
                Ok(vec![])
            }
            "response.completed" | "response.incomplete" => {
                let response = event.get("response").ok_or(())?;
                if string(response, "id")? != self.id.as_deref().ok_or(())?
                    || string(response, "status")?
                        != if kind == "response.completed" {
                            "completed"
                        } else {
                            "incomplete"
                        }
                {
                    return Err(());
                }
                let reply = super::chat_to_responses::reply(response, &self.alias)?;
                let message = reply.pointer("/choices/0/message").ok_or(())?;
                let mut calls = Vec::new();
                let mut text = None;
                for item in self.items.values() {
                    match item {
                        Item::Message { text: t, done: true, .. } => text = Some(t.as_str()),
                        Item::Function { call_id, name, arguments, done: true, .. } => calls.push(json!({"id":call_id,"type":"function","function":{"name":name,"arguments":arguments}})),
                        _ => return Err(()),
                    }
                }
                if message.get("content").and_then(Value::as_str) != text
                    || message
                        .get("tool_calls")
                        .and_then(Value::as_array)
                        .map_or(!calls.is_empty(), |v| *v != calls)
                {
                    return Err(());
                }
                let finish = reply
                    .pointer("/choices/0/finish_reason")
                    .and_then(Value::as_str)
                    .ok_or(())?;
                let mut chunks = vec![self.chunk(json!({}), Some(finish))?];
                if self.include_usage {
                    let usage = reply.get("usage").filter(|v| !v.is_null()).ok_or(())?;
                    chunks.push(json!({"id":self.id.as_ref().ok_or(())?,"object":"chat.completion.chunk","created":self.created,"model":self.alias,"choices":[],"usage":usage}));
                }
                self.finished = true;
                Ok(chunks)
            }
            _ => Err(()),
        }
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn response_metadata_counts_across_events_before_copying() {
        let mut stream = ToChat::new("alias".into(), false);
        let first_id = "r".repeat(MAX_TEXT / 2 + 32);
        stream
            .feed(&json!({"type":"response.created","response":{"id":first_id,"created_at":1}}))
            .unwrap();
        let item_id = "i".repeat(MAX_TEXT / 2);
        let event = json!({"type":"response.output_item.added","output_index":0,"item":{"id":item_id,"type":"message","role":"assistant","content":[]}});
        assert!(stream.feed(&event).is_err());
        assert!(stream.items.is_empty());
    }

    #[test]
    fn call_id_and_name_share_metadata_budget() {
        let mut stream = ToChat::new("alias".into(), false);
        stream
            .feed(&json!({"type":"response.created","response":{"id":"r","created_at":1}}))
            .unwrap();
        let id = "i".repeat(MAX_TEXT / 3);
        let call_id = "c".repeat(MAX_TEXT / 3);
        let name = "n".repeat(MAX_TEXT / 3);
        let event = json!({"type":"response.output_item.added","output_index":0,"item":{"id":id,"type":"function_call","call_id":call_id,"name":name,"arguments":""}});
        assert!(stream.feed(&event).is_err());
        assert!(stream.items.is_empty());
    }
}
