use crate::{protocol::Operation, routing::Candidate};
use axum::http::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

pub struct PromptCacheKey(String);

impl PromptCacheKey {
    fn parse(key: &str) -> Result<Self, ()> {
        if key.is_empty()
            || key.len() > 256
            || key.chars().count() > 64
            || key.chars().any(char::is_control)
        {
            return Err(());
        }
        Ok(Self(key.to_owned()))
    }

    pub fn from_grok_header(operation: Operation, headers: &HeaderMap) -> Result<Option<Self>, ()> {
        if !matches!(operation, Operation::Chat | Operation::Responses) {
            return Ok(None);
        }
        let mut values = headers.get_all("x-grok-conv-id").iter();
        let Some(value) = values.next() else {
            return Ok(None);
        };
        if values.next().is_some() {
            return Err(());
        }
        Self::parse(value.to_str().map_err(|_| ())?).map(Some)
    }

    pub fn take(operation: Operation, body: &mut Value) -> Result<Option<Self>, ()> {
        if !matches!(operation, Operation::Chat | Operation::Responses) {
            return Ok(None);
        }
        let Some(key) = body
            .get("prompt_cache_key")
            .filter(|value| !value.is_null())
        else {
            return Ok(None);
        };
        let key = Self::parse(key.as_str().ok_or(())?)?;
        body.as_object_mut()
            .expect("parsed request")
            .remove("prompt_cache_key");
        Ok(Some(key))
    }

    pub fn apply(
        &self,
        body: &mut Value,
        operation: Operation,
        caller: &str,
        alias: &str,
        candidate: &Candidate,
    ) {
        let tools = body.get("tools").map(Value::to_string).unwrap_or_default();
        body["prompt_cache_key"] = Value::String(self.scoped(&[
            caller,
            alias,
            &candidate.upstream,
            &candidate.account,
            &candidate.model,
            operation.protocol().name(),
            &tools,
        ]));
    }

    fn scoped(&self, scope: &[&str]) -> String {
        let mut hash = Sha256::new();
        hash.update(b"sluice-prompt-cache-v1");
        for part in scope
            .iter()
            .copied()
            .chain(std::iter::once(self.0.as_str()))
        {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        let mut key = String::with_capacity(64);
        for byte in hash.finalize() {
            write!(&mut key, "{byte:02x}").expect("format into String");
        }
        key
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn grok_header_accepts_one_key_on_cache_compatible_operations() {
        let mut headers = HeaderMap::new();
        headers.insert("x-grok-conv-id", "conversation".parse().unwrap());
        assert!(
            PromptCacheKey::from_grok_header(Operation::Responses, &headers)
                .unwrap()
                .is_some()
        );
        assert!(
            PromptCacheKey::from_grok_header(Operation::Messages, &headers)
                .unwrap()
                .is_none()
        );
        headers.append("x-grok-conv-id", "duplicate".parse().unwrap());
        assert!(PromptCacheKey::from_grok_header(Operation::Chat, &headers).is_err());
    }

    #[test]
    fn key_is_fixed_length_and_scope_bound() {
        let mut body = json!({"prompt_cache_key":"repeated tools", "tools": []});
        let key = PromptCacheKey::take(Operation::Chat, &mut body)
            .ok()
            .flatten()
            .unwrap();
        assert!(body.get("prompt_cache_key").is_none());
        assert_eq!(key.scoped(&["ab", "c"]).len(), 64);
        assert_ne!(key.scoped(&["ab", "c"]), key.scoped(&["a", "bc"]));
        assert!(
            PromptCacheKey::take(Operation::Responses, &mut json!({"prompt_cache_key":5})).is_err()
        );
        assert!(
            PromptCacheKey::take(Operation::Responses, &mut json!({"prompt_cache_key":"\n"}))
                .is_err()
        );
    }
}
