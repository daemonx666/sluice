use crate::{
    admin_http, extension_http,
    gateway::Gateway,
    mcp_oauth::{self, Access},
};
use axum::{
    body::to_bytes,
    http::{StatusCode, Uri},
    response::Response,
};
use serde_json::{Value, json};
use std::sync::Arc;

const MAX_RESULT: usize = 128 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ToolError {
    Unknown,
    InvalidArguments,
    Unavailable,
}

fn tool(name: &str, description: &str, schema: Value) -> Value {
    json!({"name":name,"description":description,"inputSchema":schema,
        "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}})
}

pub(crate) fn list(g: &Gateway, access: &Access) -> Value {
    let empty = json!({"type":"object","properties":{},"additionalProperties":false});
    let mut tools = vec![
        tool(
            "gateway_status",
            "Inspect the gateway configuration and account status.",
            empty.clone(),
        ),
        tool(
            "cluster_status",
            "Inspect distributed cluster status.",
            empty.clone(),
        ),
        tool(
            "query_usage",
            "Query usage records for a specified caller.",
            json!({
                "type":"object", "additionalProperties":false,
                "properties":{
                    "caller":{"type":"string","minLength":1,"maxLength":256},
                    "request_id":{"type":"string","format":"uuid"},
                    "limit":{"type":"integer","minimum":1,"maximum":100,"default":20}
                }, "required":["caller"]
            }),
        ),
    ];
    if g.config.extensions {
        tools.push(tool(
            "list_extensions",
            "List installed extension versions and active state.",
            empty,
        ));
    }
    tools.retain(|tool| {
        tool["name"]
            .as_str()
            .and_then(mcp_oauth::tool_scope)
            .is_some_and(|scope| access.allows(scope))
    });
    json!({"tools":tools})
}

fn empty_args(value: &Value) -> bool {
    value.as_object().is_some_and(|object| object.is_empty())
}

fn usage_uri(value: &Value) -> Result<Uri, ToolError> {
    let object = value.as_object().ok_or(ToolError::InvalidArguments)?;
    if object
        .keys()
        .any(|k| !matches!(k.as_str(), "caller" | "request_id" | "limit"))
    {
        return Err(ToolError::InvalidArguments);
    }
    let caller = object
        .get("caller")
        .and_then(Value::as_str)
        .filter(|s| {
            !s.is_empty() && s.len() <= 256 && s.trim() == *s && !s.chars().any(char::is_control)
        })
        .ok_or(ToolError::InvalidArguments)?;
    let request_id = match object.get("request_id") {
        None => None,
        Some(value) => {
            let input = value.as_str().ok_or(ToolError::InvalidArguments)?;
            Some(
                uuid::Uuid::parse_str(input)
                    .map_err(|_| ToolError::InvalidArguments)?
                    .to_string(),
            )
        }
    };
    let limit = match object.get("limit") {
        None => 20,
        Some(value) => value
            .as_u64()
            .filter(|n| (1..=100).contains(n))
            .ok_or(ToolError::InvalidArguments)?,
    };
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer
        .append_pair("caller", caller)
        .append_pair("limit", &limit.to_string());
    if let Some(request_id) = request_id {
        serializer.append_pair("request_id", &request_id);
    }
    format!("/admin/v1/usage?{}", serializer.finish())
        .parse()
        .map_err(|_| ToolError::InvalidArguments)
}

async fn result(response: Response) -> Result<Value, ToolError> {
    let status = response.status();
    if status == StatusCode::BAD_REQUEST {
        return Err(ToolError::InvalidArguments);
    }
    if !status.is_success() {
        return Ok(json!({"isError": true, "content": [{
            "type": "text",
            "text": "The management query is unavailable. Check the corresponding management service."
        }]}));
    }
    let bytes = to_bytes(response.into_body(), MAX_RESULT)
        .await
        .map_err(|_| ToolError::Unavailable)?;
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| ToolError::Unavailable)?;
    if !value.is_object() {
        return Err(ToolError::Unavailable);
    }
    let text = serde_json::to_string(&value).map_err(|_| ToolError::Unavailable)?;
    if text.len() > MAX_RESULT {
        return Err(ToolError::Unavailable);
    }
    Ok(json!({"content":[{"type":"text","text":text}],"structuredContent":value}))
}

pub(crate) async fn call(
    g: Arc<Gateway>,
    id: String,
    access: Access,
    params: Value,
) -> Result<Value, ToolError> {
    let params = params.as_object().ok_or(ToolError::InvalidArguments)?;
    if params
        .keys()
        .any(|key| !matches!(key.as_str(), "name" | "arguments" | "_meta"))
    {
        return Err(ToolError::InvalidArguments);
    }
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or(ToolError::InvalidArguments)?;
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let reply = match name {
        "gateway_status" => {
            if !empty_args(&args) {
                return Err(ToolError::InvalidArguments);
            }
            admin_http::status_for(g, id, access.actor, access.role).await
        }
        "cluster_status" => {
            if !empty_args(&args) {
                return Err(ToolError::InvalidArguments);
            }
            admin_http::cluster_for(g, id, access.actor).await
        }
        "query_usage" => {
            let uri = usage_uri(&args)?;
            admin_http::usage_for(g, id, access.actor, uri).await
        }
        "list_extensions" if g.config.extensions => {
            if !empty_args(&args) {
                return Err(ToolError::InvalidArguments);
            }
            extension_http::list_for(g, id, access.actor).await
        }
        _ => return Err(ToolError::Unknown),
    };
    result(reply).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_and_encodes_usage_query() {
        let uri = usage_uri(&json!({"caller":"team&other=1","limit":10})).unwrap();
        assert_eq!(uri.query(), Some("caller=team%26other%3D1&limit=10"));
        assert!(usage_uri(&json!({"caller":"team","limit":101})).is_err());
        assert!(usage_uri(&json!({"caller":"team","request_id":"bad"})).is_err());
        assert!(usage_uri(&json!({"caller":"team","extra":true})).is_err());
    }
}
