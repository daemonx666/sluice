use super::ir::{Choice, Message, Part, Request, Role, Tool};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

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
            "contents",
            "systemInstruction",
            "generationConfig",
            "tools",
            "toolConfig",
        ],
    )?;
    let mut messages = Vec::new();
    if let Some(system) = body.get("systemInstruction") {
        fields(system, &["role", "parts"])?;
        if system.get("role").is_some_and(|v| v != "system") {
            return Err(());
        }
        let parts = system
            .get("parts")
            .and_then(Value::as_array)
            .filter(|v| !v.is_empty())
            .ok_or(())?;
        let mut value = String::new();
        for part in parts {
            fields(part, &["text"])?;
            value.push_str(part.get("text").and_then(Value::as_str).ok_or(())?);
        }
        messages.push(Message {
            role: Role::System,
            parts: vec![Part::Text(value)],
        });
    }
    let mut seen = HashSet::new();
    let mut pending: HashMap<String, String> = HashMap::new();
    let mut serial = 0usize;
    let fingerprint = Sha256::digest(serde_json::to_vec(body).map_err(|_| ())?);
    let prefix = fingerprint[..12]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    for content in body
        .get("contents")
        .and_then(Value::as_array)
        .filter(|v| !v.is_empty())
        .ok_or(())?
    {
        fields(content, &["role", "parts"])?;
        let role = match content
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("user")
        {
            "user" => Role::User,
            "model" => Role::Assistant,
            _ => return Err(()),
        };
        if !pending.is_empty() && role != Role::User {
            return Err(());
        }
        let mut parts = Vec::new();
        for part in content
            .get("parts")
            .and_then(Value::as_array)
            .filter(|v| !v.is_empty())
            .ok_or(())?
        {
            fields(part, &["text", "functionCall", "functionResponse"])?;
            if part.as_object().ok_or(())?.len() != 1 {
                return Err(());
            }
            if let Some(value) = part.get("text") {
                if !pending.is_empty() {
                    return Err(());
                }
                parts.push(Part::Text(value.as_str().ok_or(())?.to_owned()));
            } else if let Some(call) = part.get("functionCall").filter(|_| role == Role::Assistant)
            {
                fields(call, &["id", "name", "args"])?;
                let name = text(call.get("name"))?;
                let id = match call.get("id") {
                    Some(value) => text(Some(value))?,
                    None => {
                        serial += 1;
                        format!("call_sluice_{prefix}_{serial}")
                    }
                };
                if !seen.insert(id.clone()) {
                    return Err(());
                }
                let arguments = call
                    .get("args")
                    .filter(|v| v.is_object())
                    .ok_or(())?
                    .clone();
                pending.insert(id.clone(), name.clone());
                parts.push(Part::Call {
                    id,
                    name,
                    arguments,
                });
            } else if let Some(result) = part.get("functionResponse").filter(|_| role == Role::User)
            {
                fields(result, &["id", "name", "response"])?;
                let name = text(result.get("name"))?;
                let id = if let Some(id) = result.get("id") {
                    text(Some(id))?
                } else {
                    let matches: Vec<_> = pending
                        .iter()
                        .filter(|(_, n)| n.as_str() == name.as_str())
                        .map(|(id, _)| id.clone())
                        .collect();
                    if matches.len() != 1 {
                        return Err(());
                    }
                    matches[0].clone()
                };
                if pending.remove(&id).as_deref() != Some(name.as_str()) {
                    return Err(());
                }
                let content = result
                    .get("response")
                    .filter(|value| value.is_object())
                    .ok_or(())?
                    .clone();
                parts.push(Part::Result { id, content });
            } else {
                return Err(());
            }
        }
        if parts.iter().any(|part| matches!(part, Part::Result { .. })) {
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
    let mut max_tokens = None;
    let mut temperature = None;
    let mut top_p = None;
    let mut stop = Vec::new();
    if let Some(config) = body.get("generationConfig") {
        fields(
            config,
            &["maxOutputTokens", "temperature", "topP", "stopSequences"],
        )?;
        max_tokens = config
            .get("maxOutputTokens")
            .map(|v| v.as_u64().filter(|n| *n > 0).ok_or(()))
            .transpose()?;
        for (key, max, slot) in [
            ("temperature", 2.0, &mut temperature),
            ("topP", 1.0, &mut top_p),
        ] {
            *slot = config
                .get(key)
                .map(|v| {
                    v.as_f64()
                        .filter(|n| (0.0..=max).contains(n))
                        .map(|_| v.clone())
                        .ok_or(())
                })
                .transpose()?;
        }
        stop = config
            .get("stopSequences")
            .map(|v| {
                v.as_array()
                    .ok_or(())?
                    .iter()
                    .map(|v| v.as_str().map(str::to_owned).ok_or(()))
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?
            .unwrap_or_default();
    }
    let mut tools = Vec::new();
    let mut names = HashSet::new();
    if let Some(list) = body.get("tools") {
        for group in list.as_array().ok_or(())? {
            fields(group, &["functionDeclarations"])?;
            for tool in group
                .get("functionDeclarations")
                .and_then(Value::as_array)
                .ok_or(())?
            {
                fields(tool, &["name", "description", "parameters"])?;
                let name = text(tool.get("name"))?;
                if !names.insert(name.clone()) {
                    return Err(());
                }
                let description = tool
                    .get("description")
                    .map(|v| v.as_str().map(str::to_owned).ok_or(()))
                    .transpose()?;
                let parameters = tool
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
    }
    let choice = body
        .get("toolConfig")
        .map(|config| {
            fields(config, &["functionCallingConfig"])?;
            let config = config.get("functionCallingConfig").ok_or(())?;
            fields(config, &["mode", "allowedFunctionNames"])?;
            let allowed = config
                .get("allowedFunctionNames")
                .map(|v| v.as_array().ok_or(()))
                .transpose()?;
            match (config.get("mode").and_then(Value::as_str), allowed) {
                (Some("AUTO"), None) => Ok(Choice::Auto),
                (Some("NONE"), None) => Ok(Choice::None),
                (Some("ANY"), None) => Ok(Choice::Required),
                (Some("ANY"), Some(names)) if names.len() == 1 => {
                    Ok(Choice::Named(text(names.first())?))
                }
                _ => Err(()),
            }
        })
        .transpose()?;
    Ok(Request {
        messages,
        tools,
        max_tokens,
        temperature,
        top_p,
        stop,
        choice,
        parallel: None,
    })
}

pub(super) fn encode(request: &Request) -> Result<Value, ()> {
    if request.parallel == Some(false) {
        return Err(());
    }
    let mut body = json!({"contents":[]});
    let mut system = None;
    let mut contents = Vec::new();
    let mut calls = HashMap::new();
    for message in &request.messages {
        if message.role == Role::Developer {
            return Err(());
        }
        if message.role == Role::System {
            if !contents.is_empty() || system.is_some() || message.parts.len() != 1 {
                return Err(());
            }
            let Part::Text(text) = &message.parts[0] else {
                return Err(());
            };
            system = Some(text.clone());
            continue;
        }
        let mut parts = Vec::new();
        for part in &message.parts {
            parts.push(match part {
                Part::Text(text) if message.role != Role::Tool => json!({"text":text}),
                Part::Call {
                    id,
                    name,
                    arguments,
                } if message.role == Role::Assistant => {
                    if calls.insert(id.clone(), name.clone()).is_some() {
                        return Err(());
                    }
                    json!({"functionCall":{"id":id,"name":name,"args":arguments}})
                }
                Part::Result { id, content } if message.role == Role::Tool => {
                    let name = calls.remove(id).ok_or(())?;
                    let response = if content.is_object() {
                        content.clone()
                    } else {
                        json!({"result":content.as_str().ok_or(())?})
                    };
                    json!({"functionResponse":{"id":id,"name":name,"response":response}})
                }
                _ => return Err(()),
            });
        }
        if parts.is_empty() {
            return Err(());
        }
        if message.role == Role::Tool {
            if let Some(last) = contents
                .last_mut()
                .filter(|v: &&mut Value| v.get("_tool_group") == Some(&json!(true)))
            {
                last["parts"].as_array_mut().ok_or(())?.extend(parts);
            } else {
                contents.push(json!({"role":"user","parts":parts,"_tool_group":true}));
            }
        } else {
            contents.push(json!({"role":if message.role == Role::Assistant { "model" } else { "user" },"parts":parts}));
        }
    }
    if !calls.is_empty() || contents.is_empty() {
        return Err(());
    }
    for content in &mut contents {
        content.as_object_mut().ok_or(())?.remove("_tool_group");
    }
    body["contents"] = Value::Array(contents);
    if let Some(system) = system {
        body["systemInstruction"] = json!({"parts":[{"text":system}]});
    }
    let mut config = json!({});
    if let Some(max) = request.max_tokens {
        config["maxOutputTokens"] = json!(max);
    }
    if let Some(value) = &request.temperature {
        config["temperature"] = value.clone();
    }
    if let Some(value) = &request.top_p {
        config["topP"] = value.clone();
    }
    if !request.stop.is_empty() {
        config["stopSequences"] = json!(request.stop);
    }
    if !config.as_object().ok_or(())?.is_empty() {
        body["generationConfig"] = config;
    }
    if !request.tools.is_empty() {
        body["tools"] = json!([{"functionDeclarations":request.tools.iter().map(|tool| {
            let mut value = json!({"name":tool.name,"parameters":tool.parameters});
            if let Some(description) = &tool.description { value["description"] = json!(description); }
            value
        }).collect::<Vec<_>>()}]);
    }
    if let Some(choice) = &request.choice {
        body["toolConfig"] = json!({"functionCallingConfig":match choice {
            Choice::Auto => json!({"mode":"AUTO"}), Choice::None => json!({"mode":"NONE"}),
            Choice::Required => json!({"mode":"ANY"}), Choice::Named(name) => json!({"mode":"ANY","allowedFunctionNames":[name]}),
        }});
    }
    Ok(body)
}
