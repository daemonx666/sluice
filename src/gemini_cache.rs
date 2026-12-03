use crate::{
    protocol::Operation,
    response_store::{ResponseStore, StoredResponse},
};
use axum::http::StatusCode;
use serde_json::{Map, Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::time::{Instant, timeout_at};

const PREFIX: &str = "cachedContents/";

pub fn public_name(request_id: &str) -> String {
    format!("{PREFIX}sluice_{}", request_id.replace('-', ""))
}

pub fn valid_public_name(name: &str) -> bool {
    name.strip_prefix("cachedContents/sluice_")
        .is_some_and(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        })
}

pub fn vendor_id(name: &str) -> Option<&str> {
    name.strip_prefix(PREFIX).filter(|id| {
        !id.is_empty()
            && id.len() <= 256
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    })
}

pub struct Reference {
    pub name: String,
    parent: Option<&'static str>,
    field: &'static str,
}

impl Reference {
    pub fn rewrite(&self, body: &mut Value, vendor: &str) {
        let object = match self.parent {
            Some(parent) => body.get_mut(parent).and_then(Value::as_object_mut),
            None => body.as_object_mut(),
        }
        .expect("parsed cached content parent");
        object.insert(self.field.into(), Value::String(vendor.to_owned()));
    }
}

pub fn reference(operation: Operation, body: &mut Value) -> Result<Option<Reference>, ()> {
    if !matches!(
        operation,
        Operation::GeminiGenerate | Operation::GeminiStream | Operation::GeminiCount
    ) {
        return Ok(None);
    }
    let mut found = None;
    let mut take = |parent, object: &mut Map<String, Value>| {
        for field in ["cachedContent", "cached_content"] {
            if let Some(value) = object.remove(field) {
                if found.is_some() {
                    return Err(());
                }
                found = Some(Reference {
                    name: value.as_str().ok_or(())?.to_owned(),
                    parent,
                    field,
                });
            }
        }
        Ok(())
    };
    let object = body.as_object_mut().ok_or(())?;
    take(None, object)?;
    if operation == Operation::GeminiCount {
        for parent in ["generateContentRequest", "generate_content_request"] {
            if let Some(data) = object.get_mut(parent).and_then(Value::as_object_mut) {
                take(Some(parent), data)?;
            }
        }
    }
    Ok(found)
}

pub fn page_query(query: Option<&str>) -> Result<(usize, Option<String>), ()> {
    let mut size = None;
    let mut token = None;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        match key.as_ref() {
            "pageSize" | "page_size" if size.is_none() => {
                size = Some(
                    value
                        .parse::<usize>()
                        .ok()
                        .filter(|n| (1..=100).contains(n))
                        .ok_or(())?,
                );
            }
            "pageToken" | "page_token" if token.is_none() && valid_public_name(&value) => {
                token = Some(value.into_owned());
            }
            _ => return Err(()),
        }
    }
    Ok((size.unwrap_or(50), token))
}

pub fn update_mask(query: Option<&str>, body: &Value) -> Option<&'static str> {
    let field = if body.get("ttl").is_some() {
        "ttl"
    } else {
        "expireTime"
    };
    let mut pairs = url::form_urlencoded::parse(query.unwrap_or("").as_bytes());
    if let Some((key, value)) = pairs.next()
        && (!matches!(key.as_ref(), "updateMask" | "update_mask")
            || (value != field && !(field == "expireTime" && value == "expire_time"))
            || pairs.next().is_some())
    {
        return None;
    }
    Some(field)
}

type CacheError = (StatusCode, &'static str);

pub async fn reply(
    operation: Operation,
    store: &ResponseStore,
    mut binding: StoredResponse,
    raw: &Value,
    deadline: Instant,
) -> Result<Value, CacheError> {
    let unavailable = (StatusCode::SERVICE_UNAVAILABLE, "cache_store_unavailable");
    if operation == Operation::GeminiCacheDelete {
        timeout_at(deadline, store.remove(&binding.caller, &binding.public_id))
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or(unavailable)?;
        return Ok(json!({}));
    }
    let invalid = (StatusCode::BAD_GATEWAY, "invalid_upstream_cache");
    let vendor = raw["name"]
        .as_str()
        .filter(|name| vendor_id(name).is_some())
        .ok_or(invalid)?;
    if !binding.upstream_id.is_empty() && binding.upstream_id != vendor {
        return Err(invalid);
    }
    let expiration = raw["expireTime"].as_str().ok_or(invalid)?;
    let expires_at = OffsetDateTime::parse(expiration, &Rfc3339)
        .map_err(|_| invalid)?
        .unix_timestamp();
    let mut clean = json!({
        "name":binding.public_id,
        "model":format!("models/{}",binding.alias),
        "expireTime":expiration,
    });
    for field in ["displayName", "createTime", "updateTime"] {
        if let Some(text) = raw[field].as_str().filter(|text| text.len() <= 512) {
            clean[field] = text.into();
        }
    }
    if let Some(usage) = raw
        .pointer("/usageMetadata/totalTokenCount")
        .and_then(Value::as_u64)
    {
        clean["usageMetadata"] = json!({"totalTokenCount":usage});
    }
    if operation == Operation::GeminiCacheCreate {
        binding.upstream_id = vendor.into();
        timeout_at(
            deadline,
            store.insert_resource(binding, clean.clone(), expires_at),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or(unavailable)?;
    } else {
        timeout_at(
            deadline,
            store.update_resource(
                &binding.caller,
                &binding.public_id,
                clean.clone(),
                expires_at,
            ),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or(unavailable)?;
    }
    Ok(clean)
}
