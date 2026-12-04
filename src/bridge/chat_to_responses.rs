use serde_json::{Map, Value, json};
use std::collections::HashSet;

fn keys(object: &Map<String, Value>, allowed: &[&str]) -> Result<(), ()> {
    object
        .keys()
        .all(|key| allowed.contains(&key.as_str()))
        .then_some(())
        .ok_or(())
}

fn nonempty(value: Option<&Value>) -> Result<&str, ()> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(())
}

pub(super) fn request(input: &Value) -> Result<Value, ()> {
    let source = input.as_object().ok_or(())?;
    keys(
        source,
        &[
            "model",
            "messages",
            "stream",
            "n",
            "store",
            "max_completion_tokens",
            "temperature",
            "top_p",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
        ],
    )?;
    let model = nonempty(source.get("model"))?;
    if source
        .get("stream")
        .is_some_and(|v| !v.is_null() && v != false)
        || source
            .get("n")
            .is_some_and(|v| !v.is_null() && v.as_u64() != Some(1))
        || source
            .get("store")
            .is_some_and(|v| !v.is_null() && v != false)
    {
        return Err(());
    }
    let messages = source.get("messages").and_then(Value::as_array).ok_or(())?;
    if messages.is_empty() {
        return Err(());
    }
    let mut items = Vec::new();
    let mut pending = HashSet::new();
    let mut seen = HashSet::new();
    for message in messages {
        let object = message.as_object().ok_or(())?;
        let role = nonempty(object.get("role"))?;
        match role {
            "system" | "developer" | "user" | "assistant" => {
                keys(object, &["role", "content", "tool_calls"])?;
                if !pending.is_empty() {
                    return Err(());
                }
                if role != "assistant" && object.contains_key("tool_calls") {
                    return Err(());
                }
                match object.get("content") {
                    Some(Value::String(text)) => items.push(json!({"role":role,"content":text})),
                    Some(Value::Null) | None
                        if role == "assistant" && object.contains_key("tool_calls") => {}
                    _ => return Err(()),
                }
                if let Some(calls) = object.get("tool_calls") {
                    let calls = calls.as_array().filter(|v| !v.is_empty()).ok_or(())?;
                    for call in calls {
                        let call = call.as_object().ok_or(())?;
                        keys(call, &["id", "type", "function"])?;
                        if call.get("type").and_then(Value::as_str) != Some("function") {
                            return Err(());
                        }
                        let id = nonempty(call.get("id"))?;
                        if !seen.insert(id.to_owned()) {
                            return Err(());
                        }
                        pending.insert(id.to_owned());
                        let function = call.get("function").and_then(Value::as_object).ok_or(())?;
                        keys(function, &["name", "arguments"])?;
                        let name = nonempty(function.get("name"))?;
                        let arguments = function
                            .get("arguments")
                            .and_then(Value::as_str)
                            .ok_or(())?;
                        super::ir::object_arguments(arguments)?;
                        items.push(json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments}));
                    }
                }
            }
            "tool" => {
                keys(object, &["role", "tool_call_id", "content"])?;
                let id = nonempty(object.get("tool_call_id"))?;
                if !pending.remove(id) {
                    return Err(());
                }
                let output = object.get("content").and_then(Value::as_str).ok_or(())?;
                items.push(json!({"type":"function_call_output","call_id":id,"output":output}));
            }
            _ => return Err(()),
        }
    }
    if !pending.is_empty() {
        return Err(());
    }
    let mut result = Map::new();
    result.insert("model".into(), model.into());
    result.insert("input".into(), Value::Array(items));
    result.insert("store".into(), false.into());
    if let Some(v) = source.get("max_completion_tokens").filter(|v| !v.is_null()) {
        if v.as_u64().is_none_or(|n| n == 0) {
            return Err(());
        }
        result.insert("max_output_tokens".into(), v.clone());
    }
    for key in ["temperature", "top_p"] {
        if let Some(v) = source.get(key).filter(|v| !v.is_null()) {
            let number = v.as_f64().ok_or(())?;
            if !(0.0..=if key == "temperature" { 2.0 } else { 1.0 }).contains(&number) {
                return Err(());
            }
            result.insert(key.into(), v.clone());
        }
    }
    if let Some(v) = source.get("parallel_tool_calls").filter(|v| !v.is_null()) {
        if !v.is_boolean() {
            return Err(());
        }
        result.insert("parallel_tool_calls".into(), v.clone());
    }
    if let Some(tools) = source.get("tools").filter(|v| !v.is_null()) {
        let mut converted = Vec::new();
        for tool in tools.as_array().ok_or(())? {
            let tool = tool.as_object().ok_or(())?;
            keys(tool, &["type", "function"])?;
            if tool.get("type").and_then(Value::as_str) != Some("function") {
                return Err(());
            }
            let f = tool.get("function").and_then(Value::as_object).ok_or(())?;
            keys(f, &["name", "description", "parameters", "strict"])?;
            let name = nonempty(f.get("name"))?;
            let mut out = Map::new();
            out.insert("type".into(), "function".into());
            out.insert("name".into(), name.into());
            for key in ["description", "parameters", "strict"] {
                if let Some(value) = f.get(key) {
                    if !value.is_null()
                        && match key {
                            "description" => !value.is_string(),
                            "parameters" => !value.is_object(),
                            _ => !value.is_boolean(),
                        }
                    {
                        return Err(());
                    }
                    if !value.is_null() {
                        out.insert(key.into(), value.clone());
                    }
                }
            }
            out.entry("strict").or_insert(Value::Bool(false));
            converted.push(Value::Object(out));
        }
        result.insert("tools".into(), Value::Array(converted));
    }
    if let Some(choice) = source.get("tool_choice").filter(|v| !v.is_null()) {
        let choice = if let Some(s) = choice.as_str() {
            if !matches!(s, "none" | "auto" | "required") {
                return Err(());
            }
            choice.clone()
        } else {
            let object = choice.as_object().ok_or(())?;
            keys(object, &["type", "function"])?;
            if object.get("type").and_then(Value::as_str) != Some("function") {
                return Err(());
            }
            let f = object
                .get("function")
                .and_then(Value::as_object)
                .ok_or(())?;
            keys(f, &["name"])?;
            json!({"type":"function","name":nonempty(f.get("name"))?})
        };
        result.insert("tool_choice".into(), choice);
    }
    Ok(Value::Object(result))
}

pub(super) fn reply(input: &Value, alias: &str) -> Result<Value, ()> {
    let root = input.as_object().ok_or(())?;
    if root.get("error").is_some_and(|v| !v.is_null()) {
        return Err(());
    }
    let id = nonempty(root.get("id"))?;
    let created = root.get("created_at").and_then(Value::as_u64).ok_or(())?;
    let status = root.get("status").and_then(Value::as_str).ok_or(())?;
    let mut content: Option<String> = None;
    let mut calls = Vec::new();
    let mut seen = HashSet::new();
    for item in root.get("output").and_then(Value::as_array).ok_or(())? {
        let object = item.as_object().ok_or(())?;
        match object.get("type").and_then(Value::as_str) {
            Some("message") => {
                keys(
                    object,
                    &["id", "type", "role", "status", "content", "phase"],
                )?;
                if content.is_some()
                    || object.get("role").and_then(Value::as_str) != Some("assistant")
                    || object.get("phase").is_some_and(|v| !v.is_null())
                    || object
                        .get("status")
                        .is_some_and(|v| !v.is_null() && v != "completed")
                {
                    return Err(());
                }
                let mut text = String::new();
                let parts = object.get("content").and_then(Value::as_array).ok_or(())?;
                if parts.is_empty() {
                    return Err(());
                }
                for part in parts {
                    let part = part.as_object().ok_or(())?;
                    keys(part, &["type", "text", "annotations", "logprobs"])?;
                    if part.get("type").and_then(Value::as_str) != Some("output_text") {
                        return Err(());
                    }
                    for key in ["annotations", "logprobs"] {
                        if part.get(key).is_some_and(|v| {
                            !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty())
                        }) {
                            return Err(());
                        }
                    }
                    text.push_str(part.get("text").and_then(Value::as_str).ok_or(())?);
                }
                content = Some(text);
            }
            Some("function_call") => {
                keys(
                    object,
                    &["id", "type", "status", "call_id", "name", "arguments"],
                )?;
                if object
                    .get("status")
                    .is_some_and(|v| !v.is_null() && v != "completed")
                {
                    return Err(());
                }
                let call_id = nonempty(object.get("call_id"))?;
                if !seen.insert(call_id.to_owned()) {
                    return Err(());
                }
                let name = nonempty(object.get("name"))?;
                let arguments = object.get("arguments").and_then(Value::as_str).ok_or(())?;
                super::ir::object_arguments(arguments)?;
                calls.push(json!({"id":call_id,"type":"function","function":{"name":name,"arguments":arguments}}));
            }
            _ => return Err(()),
        }
    }
    if content.is_none() && calls.is_empty() {
        return Err(());
    }
    let finish = match status {
        "completed" if !calls.is_empty() => "tool_calls",
        "completed" => "stop",
        "incomplete"
            if calls.is_empty()
                && input
                    .pointer("/incomplete_details/reason")
                    .and_then(Value::as_str)
                    == Some("max_output_tokens") =>
        {
            "length"
        }
        _ => return Err(()),
    };
    let mut message = Map::new();
    message.insert("role".into(), "assistant".into());
    message.insert("content".into(), content.map_or(Value::Null, Value::String));
    if !calls.is_empty() {
        message.insert("tool_calls".into(), Value::Array(calls));
    }
    let mut result = json!({"id":id,"object":"chat.completion","created":created,"model":alias,
        "choices":[{"index":0,"message":message,"finish_reason":finish,"logprobs":null}]});
    if let Some(usage) = root.get("usage").filter(|v| !v.is_null()) {
        let usage = usage.as_object().ok_or(())?;
        keys(
            usage,
            &[
                "input_tokens",
                "output_tokens",
                "total_tokens",
                "input_tokens_details",
                "output_tokens_details",
            ],
        )?;
        let mut converted = Map::new();
        for (from, to) in [
            ("input_tokens", "prompt_tokens"),
            ("output_tokens", "completion_tokens"),
            ("total_tokens", "total_tokens"),
        ] {
            let v = usage.get(from).and_then(Value::as_u64).ok_or(())?;
            converted.insert(to.into(), v.into());
        }
        for (from, to, field) in [
            (
                "input_tokens_details",
                "prompt_tokens_details",
                "cached_tokens",
            ),
            (
                "output_tokens_details",
                "completion_tokens_details",
                "reasoning_tokens",
            ),
        ] {
            if let Some(details) = usage.get(from).filter(|v| !v.is_null()) {
                let details = details.as_object().ok_or(())?;
                keys(details, &[field])?;
                if let Some(n) = details.get(field) {
                    converted.insert(to.into(), json!({(field): n.as_u64().ok_or(())?}));
                }
            }
        }
        result
            .as_object_mut()
            .ok_or(())?
            .insert("usage".into(), Value::Object(converted));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_round_trip_and_usage() {
        let request = request(&json!({"model":"alias","messages":[{"role":"assistant","content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":"ok"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}]})).unwrap();
        assert_eq!(request["input"][0]["call_id"], "c");
        assert_eq!(request["input"][1]["output"], "ok");
        assert_eq!(request["tools"][0]["strict"], false);
        assert_eq!(request["store"], false);
        let response = reply(&json!({"id":"resp_1","created_at":1,"status":"completed","output":[{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}],"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5,"input_tokens_details":{"cached_tokens":1},"output_tokens_details":{"reasoning_tokens":1}}}), "alias").unwrap();
        assert_eq!(
            response["choices"][0]["message"]["tool_calls"][0]["id"],
            "c"
        );
        assert_eq!(response["choices"][0]["finish_reason"], "tool_calls");
        assert_eq!(
            response["usage"]["prompt_tokens_details"]["cached_tokens"],
            1
        );
    }

    #[test]
    fn rejects_lossy_and_invalid_requests_or_responses() {
        assert!(
            request(
                &json!({"model":"a","messages":[{"role":"user","content":"hi"}],"stream":true})
            )
            .is_err()
        );
        assert!(request(&json!({"model":"a","messages":[{"role":"tool","tool_call_id":"c","content":"bad"}]})).is_err());
        assert!(reply(&json!({"id":"r","created_at":1,"status":"completed","output":[{"type":"reasoning"}]}), "a").is_err());
    }
}
