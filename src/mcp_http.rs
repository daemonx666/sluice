//! JSON-RPC and Streamable HTTP checks shared by the administrator and
//! business MCP endpoints, so both enforce identical wire rules.
use axum::http::{HeaderMap, header};
use serde_json::Value;

pub(crate) const LATEST: &str = "2025-11-25";
pub(crate) const SUPPORTED: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];

pub(crate) fn valid_version(headers: &HeaderMap) -> bool {
    let mut versions = headers.get_all("mcp-protocol-version").iter();
    match (versions.next(), versions.next()) {
        (None, None) => true,
        (Some(value), None) => value.to_str().ok().is_some_and(|v| SUPPORTED.contains(&v)),
        _ => false,
    }
}
pub(crate) fn accepts(headers: &HeaderMap) -> bool {
    let values = headers.get_all(header::ACCEPT);
    if values.iter().next().is_none() {
        return true;
    }
    let mut json_best: Option<(u8, f32)> = None;
    let mut sse_best: Option<(u8, f32)> = None;
    for value in values {
        let Ok(value) = value.to_str() else {
            return false;
        };
        for media in value.split(',') {
            let mut parts = media.trim().split(';');
            let name = parts.next().unwrap_or("").trim().to_ascii_lowercase();
            let mut quality = 1.0_f32;
            for param in parts {
                let (key, value) = match param.trim().split_once('=') {
                    Some(v) => v,
                    None => continue,
                };
                if key.trim().eq_ignore_ascii_case("q") {
                    let Ok(q) = value.trim().parse::<f32>() else {
                        return false;
                    };
                    if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                        return false;
                    }
                    quality = q;
                }
            }
            let rank = |specific: &str, category: &str| {
                if name == specific {
                    2
                } else if name == category {
                    1
                } else if name == "*/*" {
                    0
                } else {
                    255
                }
            };
            for (slot, specific, category) in [
                (&mut json_best, "application/json", "application/*"),
                (&mut sse_best, "text/event-stream", "text/*"),
            ] {
                let rank = rank(specific, category);
                if rank != 255
                    && slot.is_none_or(|(old, q)| rank > old || (rank == old && quality > q))
                {
                    *slot = Some((rank, quality));
                }
            }
        }
    }
    json_best.is_some_and(|(_, q)| q > 0.0) && sse_best.is_some_and(|(_, q)| q > 0.0)
}
pub(crate) fn content_type(headers: &HeaderMap) -> bool {
    let mut items = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = items.next() else {
        return false;
    };
    if items.next().is_some() {
        return false;
    }
    let Ok(value) = value.to_str() else {
        return false;
    };
    let mut parts = value.split(';');
    if !parts
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("application/json")
    {
        return false;
    }
    for part in parts {
        let Some((key, value)) = part.trim().split_once('=') else {
            return false;
        };
        if !key.trim().eq_ignore_ascii_case("charset")
            || !value.trim().trim_matches('"').eq_ignore_ascii_case("utf-8")
        {
            return false;
        }
    }
    true
}
pub(crate) fn valid_id(value: &Value) -> bool {
    value.as_str().is_some() || value.as_i64().is_some() || value.as_u64().is_some()
}
pub(crate) fn valid_response(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || !object.get("id").is_some_and(valid_id)
        || object.contains_key("method")
    {
        return false;
    }
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "jsonrpc" | "id" | "result" | "error"))
    {
        return false;
    }
    match (object.get("result"), object.get("error")) {
        (Some(_), None) => true,
        (None, Some(error)) => error.as_object().is_some_and(|v| {
            v.get("code").and_then(Value::as_i64).is_some()
                && v.get("message").and_then(Value::as_str).is_some()
        }),
        _ => false,
    }
}
pub(crate) fn valid_message(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
        && object
            .get("method")
            .and_then(Value::as_str)
            .is_some_and(|method| !method.is_empty())
        && object
            .keys()
            .all(|key| matches!(key.as_str(), "jsonrpc" | "id" | "method" | "params"))
        && object.get("id").is_none_or(valid_id)
        && object
            .get("params")
            .is_none_or(|params| params.is_object() || params.is_array())
}

/// Validates `initialize` params and returns the version the server speaks.
pub(crate) fn negotiate(params: Option<&Value>) -> Result<&'static str, ()> {
    let object = params.and_then(Value::as_object).ok_or(())?;
    let requested = object
        .get("protocolVersion")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(())?;
    if !object.get("capabilities").is_some_and(Value::is_object) {
        return Err(());
    }
    let info = object
        .get("clientInfo")
        .and_then(Value::as_object)
        .ok_or(())?;
    if info
        .get("name")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
        || info
            .get("version")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err(());
    }
    Ok(SUPPORTED
        .iter()
        .copied()
        .find(|version| *version == requested)
        .unwrap_or(LATEST))
}

/// The single `MCP-Protocol-Version` header value, when present and supported.
pub(crate) fn version_header(headers: &HeaderMap) -> Result<Option<&'static str>, ()> {
    let mut versions = headers.get_all("mcp-protocol-version").iter();
    match (versions.next(), versions.next()) {
        (None, None) => Ok(None),
        (Some(value), None) => {
            let value = value.to_str().map_err(|_| ())?;
            SUPPORTED
                .iter()
                .copied()
                .find(|version| *version == value)
                .map(Some)
                .ok_or(())
        }
        _ => Err(()),
    }
}
