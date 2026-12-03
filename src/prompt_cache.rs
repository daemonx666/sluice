use crate::{protocol::Operation, routing::Candidate};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

pub struct PromptCacheKey(String);

impl PromptCacheKey {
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
        let key = key
            .as_str()
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 256
                    && s.chars().count() <= 64
                    && !s.chars().any(char::is_control)
            })
            .ok_or(())?
            .to_owned();
        body.as_object_mut()
            .expect("parsed request")
            .remove("prompt_cache_key");
        Ok(Some(Self(key)))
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
