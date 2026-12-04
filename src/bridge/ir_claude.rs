use super::ir::{Choice, Message, Part, Request, Role, Tool, result_text};
use serde_json::{Value, json};
use std::collections::HashSet;

fn fields(value: &Value, allowed: &[&str]) -> Result<(), ()> {
    value
        .as_object()
        .filter(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
        .map(|_| ())
        .ok_or(())
}
fn text(value: Option<&Value>) -> Result<String, ()> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or(())
}

pub(super) fn decode(body: &Value) -> Result<Request, ()> {
    fields(
        body,
        &[
            "model",
            "messages",
            "system",
            "max_tokens",
            "temperature",
            "top_p",
            "stop_sequences",
            "tools",
            "tool_choice",
            "stream",
        ],
    )?;
    let max_tokens = body
        .get("max_tokens")
        .and_then(Value::as_u64)
        .filter(|n| *n > 0)
        .ok_or(())?;
    let mut messages = Vec::new();
    if let Some(system) = body.get("system").filter(|v| !v.is_null()) {
        let value = if let Some(text) = system.as_str() {
            text.to_owned()
        } else {
            let mut value = String::new();
            for part in system
                .as_array()
                .filter(|parts| !parts.is_empty())
                .ok_or(())?
            {
                fields(part, &["type", "text"])?;
                if part.get("type") != Some(&json!("text")) {
                    return Err(());
                }
                value.push_str(part.get("text").and_then(Value::as_str).ok_or(())?);
            }
            value
        };
        messages.push(Message {
            role: Role::System,
            parts: vec![Part::Text(value)],
        });
    }
    let mut pending = HashSet::new();
    let mut seen = HashSet::new();
    for message in body
        .get("messages")
        .and_then(Value::as_array)
        .filter(|v| !v.is_empty())
        .ok_or(())?
    {
        fields(message, &["role", "content"])?;
        let role = match message.get("role").and_then(Value::as_str) {
            Some("user") => Role::User,
            Some("assistant") => Role::Assistant,
            _ => return Err(()),
        };
        if !pending.is_empty() && role != Role::User {
            return Err(());
        }
        let content = message.get("content").ok_or(())?;
        let mut parts = Vec::new();
        if let Some(value) = content.as_str() {
            if !pending.is_empty() {
                return Err(());
            }
            parts.push(Part::Text(value.to_owned()));
        } else {
            for block in content.as_array().filter(|v| !v.is_empty()).ok_or(())? {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        fields(block, &["type", "text"])?;
                        if !pending.is_empty() {
                            return Err(());
                        }
                        parts.push(Part::Text(
                            block
                                .get("text")
                                .and_then(Value::as_str)
                                .ok_or(())?
                                .to_owned(),
                        ));
                    }
                    Some("tool_use") if role == Role::Assistant => {
                        fields(block, &["type", "id", "name", "input"])?;
                        let id = text(block.get("id"))?;
                        if !seen.insert(id.clone()) {
                            return Err(());
                        }
                        let name = text(block.get("name"))?;
                        let arguments = block
                            .get("input")
                            .filter(|value| value.is_object())
                            .ok_or(())?
                            .clone();
                        pending.insert(id.clone());
                        parts.push(Part::Call {
                            id,
                            name,
                            arguments,
                        });
                    }
                    Some("tool_result") if role == Role::User => {
                        fields(block, &["type", "tool_use_id", "content", "is_error"])?;
                        if block
                            .get("is_error")
                            .is_some_and(|v| v != false && !v.is_null())
                        {
                            return Err(());
                        }
                        let id = text(block.get("tool_use_id"))?;
                        if !pending.remove(&id) {
                            return Err(());
                        }
                        let content = block.get("content").ok_or(())?;
                        let content = if let Some(text) = content.as_str() {
                            text.to_owned()
                        } else {
                            let mut text = String::new();
                            for part in content.as_array().ok_or(())? {
                                fields(part, &["type", "text"])?;
                                if part.get("type") != Some(&json!("text")) {
                                    return Err(());
                                }
                                text.push_str(part.get("text").and_then(Value::as_str).ok_or(())?);
                            }
                            text
                        };
                        parts.push(Part::Result {
                            id,
                            content: Value::String(content),
                        });
                    }
                    _ => return Err(()),
                }
            }
        }
        if role == Role::User && parts.iter().any(|part| matches!(part, Part::Result { .. })) {
            if !pending.is_empty()
                || parts
                    .iter()
                    .any(|part| !matches!(part, Part::Result { .. }))
            {
                return Err(());
            }
            messages.push(Message {
                role: Role::Tool,
                parts,
            });
        } else {
            messages.push(Message { role, parts });
        }
    }
    if !pending.is_empty() {
        return Err(());
    }
    let mut tools = Vec::new();
    if let Some(list) = body.get("tools").filter(|v| !v.is_null()) {
        let mut names = HashSet::new();
        for tool in list.as_array().ok_or(())? {
            fields(tool, &["name", "description", "input_schema"])?;
            let name = text(tool.get("name"))?;
            if !names.insert(name.clone()) {
                return Err(());
            }
            let description = tool
                .get("description")
                .filter(|v| !v.is_null())
                .map(|v| v.as_str().map(str::to_owned).ok_or(()))
                .transpose()?;
            let parameters = tool
                .get("input_schema")
                .filter(|v| v.is_object())
                .ok_or(())?
                .clone();
            tools.push(Tool {
                name,
                description,
                parameters,
            });
        }
    }
    let mut parallel = None;
    let choice = body
        .get("tool_choice")
        .filter(|v| !v.is_null())
        .map(|value| {
            fields(value, &["type", "name", "disable_parallel_tool_use"])?;
            parallel = value
                .get("disable_parallel_tool_use")
                .map(|v| v.as_bool().map(|v| !v).ok_or(()))
                .transpose()?;
            match value.get("type").and_then(Value::as_str) {
                Some("auto") if value.get("name").is_none() => Ok(Choice::Auto),
                Some("any") if value.get("name").is_none() => Ok(Choice::Required),
                Some("none") if value.get("name").is_none() && parallel.is_none() => {
                    Ok(Choice::None)
                }
                Some("tool") => Ok(Choice::Named(text(value.get("name"))?)),
                _ => Err(()),
            }
        })
        .transpose()?;
    let stop = body
        .get("stop_sequences")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_array()
                .ok_or(())?
                .iter()
                .map(|v| v.as_str().map(str::to_owned).ok_or(()))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();
    let number = |key: &str| -> Result<Option<Value>, ()> {
        body.get(key)
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_f64()
                    .filter(|n| (0.0..=1.0).contains(n))
                    .map(|_| v.clone())
                    .ok_or(())
            })
            .transpose()
    };
    Ok(Request {
        messages,
        tools,
        max_tokens: Some(max_tokens),
        temperature: number("temperature")?,
        top_p: number("top_p")?,
        stop,
        choice,
        parallel,
    })
}

pub(super) fn encode(request: &Request, model: &str, streaming: bool) -> Result<Value, ()> {
    let max_tokens = request.max_tokens.ok_or(())?;
    let mut body = json!({"model":model,"max_tokens":max_tokens,"stream":streaming,"messages":[]});
    let mut system = None;
    let mut messages = Vec::new();
    for message in &request.messages {
        if message.role == Role::Developer {
            return Err(());
        }
        if message.role == Role::System {
            if !messages.is_empty() || system.is_some() || message.parts.len() != 1 {
                return Err(());
            }
            let Part::Text(text) = &message.parts[0] else {
                return Err(());
            };
            system = Some(text.clone());
            continue;
        }
        let mut content = Vec::new();
        for part in &message.parts {
            content.push(match part {
                Part::Text(text) if message.role != Role::Tool => {
                    json!({"type":"text","text":text})
                }
                Part::Call {
                    id,
                    name,
                    arguments,
                } if message.role == Role::Assistant => {
                    json!({"type":"tool_use","id":id,"name":name,"input":arguments})
                }
                Part::Result { id, content } if message.role == Role::Tool => {
                    json!({"type":"tool_result","tool_use_id":id,"content":result_text(content)?})
                }
                _ => return Err(()),
            });
        }
        if content.is_empty() {
            return Err(());
        }
        if message.role == Role::Tool {
            if let Some(last) = messages
                .last_mut()
                .filter(|v: &&mut Value| v.get("_tool_group") == Some(&json!(true)))
            {
                last["content"].as_array_mut().ok_or(())?.extend(content);
            } else {
                messages.push(json!({"role":"user","content":content,"_tool_group":true}));
            }
        } else {
            messages.push(json!({"role":if message.role == Role::Assistant { "assistant" } else { "user" },"content":content}));
        }
    }
    for message in &mut messages {
        message.as_object_mut().ok_or(())?.remove("_tool_group");
    }
    if messages.is_empty() {
        return Err(());
    }
    body["messages"] = Value::Array(messages);
    if let Some(system) = system {
        body["system"] = system.into();
    }
    for (key, value) in [
        ("temperature", &request.temperature),
        ("top_p", &request.top_p),
    ] {
        if let Some(value) = value {
            if value.as_f64().is_none_or(|n| !(0.0..=1.0).contains(&n)) {
                return Err(());
            }
            body[key] = value.clone();
        }
    }
    if !request.stop.is_empty() {
        body["stop_sequences"] = json!(request.stop);
    }
    if !request.tools.is_empty() {
        body["tools"] = Value::Array(
            request
                .tools
                .iter()
                .map(|tool| {
                    let mut value = json!({"name":tool.name,"input_schema":tool.parameters});
                    if let Some(description) = &tool.description {
                        value["description"] = json!(description);
                    }
                    value
                })
                .collect(),
        );
    }
    if request.choice.is_some() || request.parallel.is_some() {
        let mut value = match request.choice.as_ref().unwrap_or(&Choice::Auto) {
            Choice::Auto => json!({"type":"auto"}),
            Choice::None => json!({"type":"none"}),
            Choice::Required => json!({"type":"any"}),
            Choice::Named(name) => json!({"type":"tool","name":name}),
        };
        if let Some(parallel) = request.parallel {
            if value["type"] == "none" {
                return Err(());
            }
            value["disable_parallel_tool_use"] = json!(!parallel);
        }
        body["tool_choice"] = value;
    }
    Ok(body)
}
