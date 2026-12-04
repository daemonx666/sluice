use super::ir::{Choice, Message, Part, Request, Role, Tool, object_arguments, result_text};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

fn fields(value: &Value, allowed: &[&str]) -> Result<(), ()> {
    value
        .as_object()
        .filter(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
        .map(|_| ())
        .ok_or(())
}

fn name(value: Option<&Value>) -> Result<String, ()> {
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
            "stream",
            "stream_options",
            "n",
            "store",
            "max_tokens",
            "max_completion_tokens",
            "temperature",
            "top_p",
            "stop",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
        ],
    )?;
    if body
        .get("n")
        .is_some_and(|v| !v.is_null() && v.as_u64() != Some(1))
        || body
            .get("store")
            .is_some_and(|v| !v.is_null() && v != false)
        || body.get("max_tokens").is_some_and(|v| !v.is_null())
            && body
                .get("max_completion_tokens")
                .is_some_and(|v| !v.is_null())
    {
        return Err(());
    }
    if let Some(options) = body.get("stream_options").filter(|v| !v.is_null()) {
        fields(options, &["include_usage"])?;
        if body.get("stream") != Some(&json!(true))
            || options
                .get("include_usage")
                .and_then(Value::as_bool)
                .is_none()
        {
            return Err(());
        }
    }
    let max_tokens = body
        .get("max_completion_tokens")
        .filter(|v| !v.is_null())
        .or_else(|| body.get("max_tokens").filter(|v| !v.is_null()))
        .map(|v| v.as_u64().filter(|n| *n > 0).ok_or(()))
        .transpose()?;
    let mut messages = Vec::new();
    let mut pending = HashMap::new();
    let mut seen = HashSet::new();
    for message in body
        .get("messages")
        .and_then(Value::as_array)
        .filter(|v| !v.is_empty())
        .ok_or(())?
    {
        let role = name(message.get("role"))?;
        match role.as_str() {
            "system" | "developer" | "user" | "assistant" => {
                fields(message, &["role", "content", "tool_calls"])?;
                if !pending.is_empty()
                    || (role != "assistant" && message.get("tool_calls").is_some())
                {
                    return Err(());
                }
                let mut parts = Vec::new();
                match message.get("content") {
                    Some(Value::String(text)) => parts.push(Part::Text(text.clone())),
                    None | Some(Value::Null)
                        if role == "assistant" && message.get("tool_calls").is_some() => {}
                    _ => return Err(()),
                }
                if let Some(calls) = message.get("tool_calls") {
                    for call in calls.as_array().filter(|v| !v.is_empty()).ok_or(())? {
                        fields(call, &["id", "type", "function"])?;
                        if call.get("type") != Some(&json!("function")) {
                            return Err(());
                        }
                        let id = name(call.get("id"))?;
                        if !seen.insert(id.clone()) {
                            return Err(());
                        }
                        let function = call.get("function").ok_or(())?;
                        fields(function, &["name", "arguments"])?;
                        let function_name = name(function.get("name"))?;
                        let arguments = object_arguments(
                            function
                                .get("arguments")
                                .and_then(Value::as_str)
                                .ok_or(())?,
                        )?;
                        pending.insert(id.clone(), function_name.clone());
                        parts.push(Part::Call {
                            id,
                            name: function_name,
                            arguments,
                        });
                    }
                }
                messages.push(Message {
                    role: match role.as_str() {
                        "system" => Role::System,
                        "developer" => Role::Developer,
                        "user" => Role::User,
                        _ => Role::Assistant,
                    },
                    parts,
                });
            }
            "tool" => {
                fields(message, &["role", "tool_call_id", "content"])?;
                let id = name(message.get("tool_call_id"))?;
                if pending.remove(&id).is_none() {
                    return Err(());
                }
                let content = message
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or(())?
                    .to_owned();
                messages.push(Message {
                    role: Role::Tool,
                    parts: vec![Part::Result {
                        id,
                        content: Value::String(content),
                    }],
                });
            }
            _ => return Err(()),
        }
    }
    if !pending.is_empty() {
        return Err(());
    }
    let mut tools = Vec::new();
    if let Some(list) = body.get("tools").filter(|v| !v.is_null()) {
        let mut names = HashSet::new();
        for tool in list.as_array().ok_or(())? {
            fields(tool, &["type", "function"])?;
            if tool.get("type") != Some(&json!("function")) {
                return Err(());
            }
            let function = tool.get("function").ok_or(())?;
            fields(function, &["name", "description", "parameters", "strict"])?;
            if function
                .get("strict")
                .is_some_and(|v| !v.is_null() && v != false)
            {
                return Err(());
            }
            let name = name(function.get("name"))?;
            if !names.insert(name.clone()) {
                return Err(());
            }
            let description = function
                .get("description")
                .filter(|v| !v.is_null())
                .map(|v| v.as_str().map(str::to_owned).ok_or(()))
                .transpose()?;
            let parameters = function
                .get("parameters")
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
    let choice = body
        .get("tool_choice")
        .filter(|v| !v.is_null())
        .map(|v| match v.as_str() {
            Some("auto") => Ok(Choice::Auto),
            Some("none") => Ok(Choice::None),
            Some("required") => Ok(Choice::Required),
            None => {
                fields(v, &["type", "function"])?;
                if v.get("type") != Some(&json!("function")) {
                    return Err(());
                }
                let function = v.get("function").ok_or(())?;
                fields(function, &["name"])?;
                Ok(Choice::Named(name(function.get("name"))?))
            }
            _ => Err(()),
        })
        .transpose()?;
    let stop = match body.get("stop").filter(|v| !v.is_null()) {
        None => Vec::new(),
        Some(Value::String(v)) => vec![v.clone()],
        Some(Value::Array(values)) => values
            .iter()
            .map(|v| v.as_str().map(str::to_owned).ok_or(()))
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err(()),
    };
    let number = |key: &str, max: f64| -> Result<Option<Value>, ()> {
        body.get(key)
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_f64()
                    .filter(|n| (0.0..=max).contains(n))
                    .map(|_| v.clone())
                    .ok_or(())
            })
            .transpose()
    };
    let parallel = body
        .get("parallel_tool_calls")
        .filter(|v| !v.is_null())
        .map(|v| v.as_bool().ok_or(()))
        .transpose()?;
    Ok(Request {
        messages,
        tools,
        max_tokens,
        temperature: number("temperature", 2.0)?,
        top_p: number("top_p", 1.0)?,
        stop,
        choice,
        parallel,
    })
}

pub(super) fn encode(request: &Request, model: &str, streaming: bool) -> Result<Value, ()> {
    let mut messages = Vec::new();
    for message in &request.messages {
        if message.role == Role::Tool {
            for part in &message.parts {
                let Part::Result { id, content } = part else {
                    return Err(());
                };
                messages
                    .push(json!({"role":"tool","tool_call_id":id,"content":result_text(content)?}));
            }
            continue;
        }
        let mut text = None;
        let mut calls = Vec::new();
        for part in &message.parts {
            match part {
                Part::Text(value) if calls.is_empty() => {
                    text.get_or_insert_with(String::new).push_str(value)
                }
                Part::Call {
                    id,
                    name,
                    arguments,
                } if message.role == Role::Assistant => {
                    calls.push(json!({"id":id,"type":"function","function":{"name":name,"arguments":serde_json::to_string(arguments).map_err(|_| ())?}}));
                }
                _ => return Err(()),
            }
        }
        if text.is_none() && calls.is_empty() {
            return Err(());
        }
        let mut value = json!({"role":match message.role { Role::System => "system", Role::Developer => "developer", Role::User => "user", Role::Assistant => "assistant", Role::Tool => unreachable!() },"content":text});
        if !calls.is_empty() {
            value["tool_calls"] = Value::Array(calls);
        }
        messages.push(value);
    }
    let mut body = json!({"model":model,"messages":messages,"stream":streaming});
    if streaming {
        body["stream_options"] = json!({"include_usage":true});
    }
    if let Some(max) = request.max_tokens {
        body["max_completion_tokens"] = json!(max);
    }
    if let Some(value) = &request.temperature {
        body["temperature"] = value.clone();
    }
    if let Some(value) = &request.top_p {
        body["top_p"] = value.clone();
    }
    if !request.stop.is_empty() {
        body["stop"] = json!(request.stop);
    }
    if let Some(parallel) = request.parallel {
        body["parallel_tool_calls"] = json!(parallel);
    }
    if !request.tools.is_empty() {
        body["tools"] = Value::Array(
            request
                .tools
                .iter()
                .map(|tool| {
                    let mut function = json!({"name":tool.name,"parameters":tool.parameters});
                    if let Some(description) = &tool.description {
                        function["description"] = json!(description);
                    }
                    json!({"type":"function","function":function})
                })
                .collect(),
        );
    }
    if let Some(choice) = &request.choice {
        body["tool_choice"] = match choice {
            Choice::Auto => json!("auto"),
            Choice::None => json!("none"),
            Choice::Required => json!("required"),
            Choice::Named(name) => json!({"type":"function","function":{"name":name}}),
        };
    }
    Ok(body)
}
