use serde_json::{Map, Value, json};

fn fields(value: &Value, allowed: &[&str]) -> Result<(), ()> {
    let obj = value.as_object().ok_or(())?;
    if obj.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(());
    }
    Ok(())
}

fn string(value: Option<&Value>) -> Result<&str, ()> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(())
}

fn content(value: &Value, role: &str) -> Result<Value, ()> {
    if value.is_string() {
        return Ok(value.clone());
    }
    let mut text = String::new();
    for part in value.as_array().ok_or(())? {
        fields(part, &["type", "text"])?;
        let kind = string(part.get("type"))?;
        if kind != "input_text" && !(role == "assistant" && kind == "output_text") {
            return Err(());
        }
        text.push_str(part.get("text").and_then(Value::as_str).ok_or(())?);
    }
    Ok(Value::String(text))
}

pub(super) fn request(input: &Value) -> Result<Value, ()> {
    fields(
        input,
        &[
            "model",
            "input",
            "instructions",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
            "temperature",
            "top_p",
            "max_output_tokens",
            "stream",
            "store",
        ],
    )?;
    if input
        .get("stream")
        .is_some_and(|v| v != false && !v.is_null())
        || input
            .get("store")
            .is_some_and(|v| v != false && !v.is_null())
    {
        return Err(());
    }
    let mut messages = Vec::new();
    if let Some(instructions) = input.get("instructions").filter(|v| !v.is_null()) {
        messages.push(json!({"role":"developer","content":instructions.as_str().ok_or(())?}));
    }
    let source = input.get("input").ok_or(())?;
    if let Some(text) = source.as_str() {
        messages.push(json!({"role":"user","content":text}));
    } else {
        for item in source.as_array().ok_or(())? {
            if item
                .get("status")
                .is_some_and(|v| !v.is_null() && v != "completed")
            {
                return Err(());
            }
            match item.get("type").and_then(Value::as_str) {
                Some("function_call") => {
                    fields(
                        item,
                        &["type", "id", "call_id", "name", "arguments", "status"],
                    )?;
                    let arguments = item.get("arguments").and_then(Value::as_str).ok_or(())?;
                    super::ir::object_arguments(arguments)?;
                    let call = json!({"id":string(item.get("call_id"))?,"type":"function","function":{"name":string(item.get("name"))?,"arguments":arguments}});
                    if let Some(last) = messages
                        .last_mut()
                        .filter(|m: &&mut Value| m.get("tool_calls").is_some())
                    {
                        last["tool_calls"].as_array_mut().ok_or(())?.push(call);
                    } else {
                        messages
                            .push(json!({"role":"assistant","content":null,"tool_calls":[call]}));
                    }
                }
                Some("function_call_output") => {
                    fields(item, &["type", "id", "call_id", "output", "status"])?;
                    messages.push(json!({"role":"tool","tool_call_id":string(item.get("call_id"))?,"content":item.get("output").and_then(Value::as_str).ok_or(())?}));
                }
                None | Some("message") => {
                    fields(item, &["type", "role", "content", "id", "status"])?;
                    let role = string(item.get("role"))?;
                    if !matches!(role, "user" | "assistant" | "system" | "developer") {
                        return Err(());
                    }
                    messages.push(json!({"role":role,"content":content(item.get("content").ok_or(())?, role)?}));
                }
                _ => return Err(()),
            }
        }
    }
    let mut result = Map::new();
    result.insert(
        "model".into(),
        Value::String(string(input.get("model"))?.into()),
    );
    result.insert("messages".into(), Value::Array(messages));
    for key in ["temperature", "top_p", "parallel_tool_calls"] {
        if let Some(value) = input.get(key).filter(|v| !v.is_null()) {
            result.insert(key.into(), value.clone());
        }
    }
    if let Some(v) = input.get("max_output_tokens").filter(|v| !v.is_null()) {
        result.insert("max_completion_tokens".into(), v.clone());
    }
    if let Some(tools) = input.get("tools").filter(|v| !v.is_null()) {
        let mut mapped = Vec::new();
        for tool in tools.as_array().ok_or(())? {
            fields(
                tool,
                &["type", "name", "description", "parameters", "strict"],
            )?;
            if tool.get("type").and_then(Value::as_str) != Some("function") {
                return Err(());
            }
            let mut function = Map::new();
            function.insert(
                "name".into(),
                Value::String(string(tool.get("name"))?.into()),
            );
            for key in ["description", "parameters", "strict"] {
                if let Some(value) = tool.get(key) {
                    function.insert(key.into(), value.clone());
                }
            }
            mapped.push(json!({"type":"function","function":function}));
        }
        result.insert("tools".into(), Value::Array(mapped));
    }
    if let Some(choice) = input.get("tool_choice").filter(|v| !v.is_null()) {
        let mapped = match choice {
            Value::String(s) if matches!(s.as_str(), "auto" | "none" | "required") => {
                choice.clone()
            }
            Value::Object(_) => {
                fields(choice, &["type", "name"])?;
                if choice.get("type").and_then(Value::as_str) != Some("function") {
                    return Err(());
                }
                json!({"type":"function","function":{"name":string(choice.get("name"))?}})
            }
            _ => return Err(()),
        };
        result.insert("tool_choice".into(), mapped);
    }
    Ok(Value::Object(result))
}

pub(super) fn reply(input: &Value, alias: &str) -> Result<Value, ()> {
    let choices = input.get("choices").and_then(Value::as_array).ok_or(())?;
    if choices.len() != 1 {
        return Err(());
    }
    let choice = &choices[0];
    if choice.get("index").and_then(Value::as_u64) != Some(0)
        || choice.get("logprobs").is_some_and(|v| !v.is_null())
    {
        return Err(());
    }
    let message = choice.get("message").ok_or(())?;
    fields(
        message,
        &["role", "content", "tool_calls", "refusal", "annotations"],
    )?;
    if message.get("role").and_then(Value::as_str) != Some("assistant")
        || message.get("refusal").is_some_and(|v| !v.is_null())
        || message
            .get("annotations")
            .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return Err(());
    }
    let finish = string(choice.get("finish_reason"))?;
    if !matches!(finish, "stop" | "length" | "tool_calls") {
        return Err(());
    }
    let mut output = Vec::new();
    if let Some(text) = message.get("content").filter(|v| !v.is_null()) {
        output.push(json!({"id":format!("msg_sluice_{}", uuid::Uuid::new_v4().simple()),"type":"message","role":"assistant","status":if finish == "length" {"incomplete"} else {"completed"},"content":[{"type":"output_text","text":text.as_str().ok_or(())?,"annotations":[],"logprobs":[]}]}));
    }
    if let Some(calls) = message.get("tool_calls").filter(|v| !v.is_null()) {
        for call in calls.as_array().ok_or(())? {
            fields(call, &["id", "type", "function"])?;
            if call.get("type").and_then(Value::as_str) != Some("function") {
                return Err(());
            }
            let function = call.get("function").ok_or(())?;
            fields(function, &["name", "arguments"])?;
            super::ir::object_arguments(
                function
                    .get("arguments")
                    .and_then(Value::as_str)
                    .ok_or(())?,
            )?;
            output.push(json!({"id":format!("fc_sluice_{}", uuid::Uuid::new_v4().simple()),"type":"function_call","status":"completed","call_id":string(call.get("id"))?,"name":string(function.get("name"))?,"arguments":function.get("arguments").and_then(Value::as_str).ok_or(())?}));
        }
    }
    let has_calls = output.iter().any(|item| item["type"] == "function_call");
    if (finish == "tool_calls") != has_calls {
        return Err(());
    }
    let usage = match input.get("usage").filter(|v| !v.is_null()) {
        Some(usage) => {
            let prompt = usage
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .ok_or(())?;
            let completion = usage
                .get("completion_tokens")
                .and_then(Value::as_u64)
                .ok_or(())?;
            let total = usage
                .get("total_tokens")
                .and_then(Value::as_u64)
                .ok_or(())?;
            let mut translated =
                json!({"input_tokens":prompt,"output_tokens":completion,"total_tokens":total});
            if let Some(cached) = usage
                .pointer("/prompt_tokens_details/cached_tokens")
                .and_then(Value::as_u64)
            {
                translated["input_tokens_details"] = json!({"cached_tokens":cached});
            }
            if let Some(reasoning) = usage
                .pointer("/completion_tokens_details/reasoning_tokens")
                .and_then(Value::as_u64)
            {
                translated["output_tokens_details"] = json!({"reasoning_tokens":reasoning});
            }
            translated
        }
        None => Value::Null,
    };
    Ok(
        json!({"id":format!("resp_sluice_ephemeral_{}", uuid::Uuid::new_v4().simple()),"object":"response","created_at":input.get("created").and_then(Value::as_u64).ok_or(())?,"model":alias,"status":if finish == "length" {"incomplete"} else {"completed"},"incomplete_details":if finish == "length" {json!({"reason":"max_output_tokens"})} else {Value::Null},"error":null,"output":output,"usage":usage,"store":false,"parallel_tool_calls":true,"tool_choice":"auto","tools":[],"text":{"format":{"type":"text"}}}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn converts_tool_round_trip() {
        let request = request(&json!({"model":"m","store":false,"instructions":"help","input":[{"type":"function_call","name":"f","arguments":"{}","call_id":"c"},{"type":"function_call_output","call_id":"c","output":"ok"}],"tools":[{"type":"function","name":"f","parameters":{"type":"object"}}]})).unwrap();
        assert_eq!(request["messages"][1]["tool_calls"][0]["id"], "c");
        assert_eq!(request["messages"][2]["tool_call_id"], "c");
        let response = reply(&json!({"created":1,"choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}), "public").unwrap();
        assert_eq!(response["output"][0]["call_id"], "c");
        assert_eq!(response["model"], "public");
    }
    #[test]
    fn rejects_unmappable_fields_and_truncation_is_not_success() {
        assert!(request(&json!({"model":"m","input":"hi","store":true})).is_err());
        assert!(request(&json!({"model":"m","input":"hi","previous_response_id":"r"})).is_err());
        let result = reply(&json!({"created":1,"choices":[{"index":0,"finish_reason":"length","message":{"role":"assistant","content":"partial"}}]}), "m").unwrap();
        assert_eq!(result["status"], "incomplete");
    }
}
