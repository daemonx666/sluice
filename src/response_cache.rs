use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub callers: BTreeSet<String>,
    pub ttl_secs: u64,
    pub max_entries: usize,
    pub max_total_bytes: usize,
    pub max_entry_bytes: usize,
}

impl Config {
    pub fn validate(
        &self,
        callers: &BTreeMap<String, crate::config::Caller>,
    ) -> Result<(), String> {
        if self.callers.is_empty() || self.callers.iter().any(|id| !callers.contains_key(id)) {
            return Err("response cache requires known callers".into());
        }
        if !(1..=86_400).contains(&self.ttl_secs)
            || !(1..=100_000).contains(&self.max_entries)
            || !(1..=1_073_741_824).contains(&self.max_total_bytes)
            || self.max_entry_bytes == 0
            || self.max_entry_bytes > self.max_total_bytes
        {
            return Err("invalid response cache limits".into());
        }
        Ok(())
    }
}

type Key = [u8; 32];
struct Entry {
    data: Vec<u8>,
    expires: Instant,
}

#[derive(Default)]
struct State {
    entries: HashMap<Key, Entry>,
    expiry: BTreeSet<(Instant, Key)>,
    bytes: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl State {
    fn remove(&mut self, key: &Key) {
        if let Some(entry) = self.entries.remove(key) {
            self.expiry.remove(&(entry.expires, *key));
            self.bytes -= entry.data.len();
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        while let Some((expires, key)) = self.expiry.first().copied() {
            if expires > now {
                break;
            }
            self.remove(&key);
        }
    }
}

pub struct Cache {
    config: Config,
    state: Mutex<State>,
}

impl Cache {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            state: Mutex::new(State::default()),
        }
    }

    pub fn enabled(&self, caller: &str) -> bool {
        self.config.callers.contains(caller)
    }

    pub fn key(parts: &[&[u8]]) -> Key {
        let mut hash = Sha256::new();
        for part in parts {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        hash.finalize().into()
    }

    pub fn get(&self, key: &Key) -> Option<Value> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .entries
            .get(key)
            .is_some_and(|entry| entry.expires <= Instant::now())
        {
            state.remove(key);
        }
        let data = state.entries.get(key).map(|entry| entry.data.clone());
        drop(state);
        let value = data.and_then(|bytes| serde_json::from_slice(&bytes).ok());
        if value.is_none() {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.misses = state.misses.saturating_add(1);
            crate::metrics::response_cache_event("miss");
        }
        value
    }

    pub fn served(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.hits = state.hits.saturating_add(1);
        crate::metrics::response_cache_event("hit");
    }

    pub fn put(&self, key: Key, value: &Value) {
        let Ok(data) = serde_json::to_vec(value) else {
            return;
        };
        if data.len() > self.config.max_entry_bytes || data.len() > self.config.max_total_bytes {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        state.remove(&key);
        while state.entries.len() >= self.config.max_entries
            || state.bytes > self.config.max_total_bytes - data.len()
        {
            let Some((_, oldest)) = state.expiry.first().copied() else {
                break;
            };
            state.remove(&oldest);
            state.evictions = state.evictions.saturating_add(1);
            crate::metrics::response_cache_event("evict");
        }
        let expires = Instant::now() + Duration::from_secs(self.config.ttl_secs);
        state.bytes += data.len();
        state.entries.insert(key, Entry { data, expires });
        state.expiry.insert((expires, key));
    }

    pub fn status(&self) -> Value {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        serde_json::json!({"config":self.config,"entries":state.entries.len(),"bytes":state.bytes,
            "hits":state.hits,"misses":state.misses,"evictions":state.evictions})
    }
}

pub fn eligible_request(input: &Value) -> bool {
    let Some(object) = input.as_object() else {
        return false;
    };
    const FIELDS: &[&str] = &[
        "model",
        "messages",
        "stream",
        "temperature",
        "top_p",
        "n",
        "max_tokens",
        "max_completion_tokens",
        "stop",
        "presence_penalty",
        "frequency_penalty",
        "logit_bias",
        "logprobs",
        "top_logprobs",
        "seed",
        "response_format",
        "user",
        "service_tier",
        "store",
        "stream_options",
        "reasoning_effort",
        "verbosity",
    ];
    if object.keys().any(|key| !FIELDS.contains(&key.as_str())) {
        return false;
    }
    if object
        .get("store")
        .is_some_and(|value| value != &Value::Bool(false))
    {
        return false;
    }
    object
        .get("messages")
        .and_then(Value::as_array)
        .is_some_and(|messages| {
            !messages.is_empty()
                && messages.iter().all(|message| {
                    let Some(message) = message.as_object() else {
                        return false;
                    };
                    matches!(
                        message.get("role").and_then(Value::as_str),
                        Some("system" | "developer" | "user" | "assistant")
                    ) && message.get("content").is_some_and(Value::is_string)
                        && message
                            .keys()
                            .all(|key| matches!(key.as_str(), "role" | "content" | "name"))
                })
        })
}

pub fn eligible_reply(value: &Value) -> bool {
    let choices = value.get("choices").and_then(Value::as_array);
    let valid_choices = choices.is_some_and(|choices| {
        !choices.is_empty()
            && choices.iter().all(|choice| {
                choice.get("finish_reason").and_then(Value::as_str) == Some("stop")
                    && choice.pointer("/message/role").and_then(Value::as_str) == Some("assistant")
                    && choice
                        .pointer("/message/content")
                        .is_some_and(Value::is_string)
                    && choice.pointer("/message/tool_calls").is_none()
                    && choice.pointer("/message/function_call").is_none()
                    && choice.pointer("/message/audio").is_none()
            })
    });
    let Some(usage) = value.get("usage") else {
        return false;
    };
    let Some(fields) = usage.as_object() else {
        return false;
    };
    const USAGE_FIELDS: &[&str] = &[
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "prompt_tokens_details",
        "completion_tokens_details",
    ];
    if fields
        .keys()
        .any(|key| !USAGE_FIELDS.contains(&key.as_str()))
    {
        return false;
    }
    for (name, allowed) in [
        (
            "prompt_tokens_details",
            &["cached_tokens", "audio_tokens"][..],
        ),
        (
            "completion_tokens_details",
            &[
                "reasoning_tokens",
                "audio_tokens",
                "accepted_prediction_tokens",
                "rejected_prediction_tokens",
            ][..],
        ),
    ] {
        if let Some(details) = fields.get(name) {
            let Some(details) = details.as_object() else {
                return false;
            };
            if details
                .iter()
                .any(|(key, value)| !allowed.contains(&key.as_str()) || value.as_u64().is_none())
            {
                return false;
            }
        }
    }
    let n = |key| {
        usage
            .get(key)
            .and_then(Value::as_u64)
            .filter(|n| *n <= i64::MAX as u64)
    };
    let valid_usage = match (
        n("prompt_tokens"),
        n("completion_tokens"),
        n("total_tokens"),
    ) {
        (Some(p), Some(c), Some(t)) => {
            p.checked_add(c) == Some(t)
                && usage
                    .pointer("/prompt_tokens_details/cached_tokens")
                    .and_then(Value::as_u64)
                    .is_none_or(|cached| cached <= p)
        }
        _ => false,
    };
    valid_choices && valid_usage
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    fn cache(entries: usize, total: usize, entry: usize) -> Cache {
        Cache::new(Config {
            callers: ["a".to_owned()].into_iter().collect(),
            ttl_secs: 1,
            max_entries: entries,
            max_total_bytes: total,
            max_entry_bytes: entry,
        })
    }

    #[test]
    fn keys_are_length_delimited_and_scope_bound() {
        assert_ne!(Cache::key(&[b"ab", b"c"]), Cache::key(&[b"a", b"bc"]));
        assert_ne!(
            Cache::key(&[b"a", b"request"]),
            Cache::key(&[b"b", b"request"])
        );
        assert_ne!(Cache::key(&[b"a", b"old"]), Cache::key(&[b"a", b"new"]));
    }

    #[test]
    fn enforces_entries_bytes_expiry_and_replacement() {
        let cache = cache(2, 12, 6);
        let a = Cache::key(&[b"a"]);
        let b = Cache::key(&[b"b"]);
        let c = Cache::key(&[b"c"]);
        cache.put(a, &json!("a"));
        cache.put(a, &json!("bb"));
        assert_eq!(cache.status()["entries"], 1);
        assert_eq!(cache.status()["bytes"], 4);
        cache.put(b, &json!("ccc"));
        cache.put(c, &json!("ddd"));
        assert!(cache.get(&a).is_none());
        assert_eq!(cache.status()["evictions"], 1);
        cache.put(a, &json!("too large"));
        assert!(cache.get(&a).is_none());
        {
            let mut state = cache.state.lock().unwrap();
            let old = state.entries[&b].expires;
            state.expiry.remove(&(old, b));
            let expired = Instant::now() - Duration::from_millis(1);
            state.entries.get_mut(&b).unwrap().expires = expired;
            state.expiry.insert((expired, b));
        }
        assert!(cache.get(&b).is_none());
        assert_eq!(cache.status()["bytes"], 5);
    }

    #[test]
    fn concurrent_replacements_keep_accounting_bounded() {
        let cache = Arc::new(cache(3, 50, 20));
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let cache = cache.clone();
                scope.spawn(move || {
                    for i in 0..100 {
                        let key = Cache::key(&[&[(worker + i) % 5]]);
                        cache.put(key, &json!("value"));
                        let _ = cache.get(&key);
                    }
                });
            }
        });
        let state = cache.state.lock().unwrap();
        assert!(state.entries.len() <= 3 && state.bytes <= 50);
        assert_eq!(
            state.bytes,
            state
                .entries
                .values()
                .map(|entry| entry.data.len())
                .sum::<usize>()
        );
        assert_eq!(state.expiry.len(), state.entries.len());
        for (key, entry) in &state.entries {
            assert!(state.expiry.contains(&(entry.expires, *key)));
        }
    }

    #[test]
    fn large_eviction_and_replacement_keep_index_consistent() {
        let cache = cache(2_000, 20_000, 20_000);
        for i in 0u32..1_000 {
            let key = Cache::key(&[&i.to_be_bytes()]);
            cache.put(key, &json!("x"));
            cache.put(key, &json!("yy"));
        }
        let large = Cache::key(&[b"large"]);
        cache.put(large, &json!("z".repeat(18_000)));
        let state = cache.state.lock().unwrap();
        assert!(state.entries.contains_key(&large));
        assert!(state.evictions > 0);
        assert!(state.bytes <= 20_000);
        assert_eq!(state.expiry.len(), state.entries.len());
        for (key, entry) in &state.entries {
            assert!(state.expiry.contains(&(entry.expires, *key)));
        }
        assert_eq!(
            state.bytes,
            state
                .entries
                .values()
                .map(|entry| entry.data.len())
                .sum::<usize>()
        );
    }

    #[test]
    fn rejects_tools_media_incomplete_and_missing_usage() {
        let request = json!({"model":"chat","messages":[{"role":"user","content":"hello"}]});
        assert!(eligible_request(&request));
        for extra in [
            json!({"tools":[]}),
            json!({"store":true}),
            json!({"modalities":["audio"]}),
            json!({"session_id":"vendor-session"}),
            json!({"video":{"url":"https://example.invalid"}}),
        ] {
            let mut request = request.clone();
            request
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            assert!(!eligible_request(&request));
        }
        let mut vendor_message = request.clone();
        vendor_message["messages"][0]["vendor_media"] = json!("attachment");
        assert!(!eligible_request(&vendor_message));
        let mut reply = json!({"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}});
        assert!(eligible_reply(&reply));
        reply["choices"][0]["finish_reason"] = json!("tool_calls");
        assert!(!eligible_reply(&reply));
        reply["choices"][0]["finish_reason"] = json!("stop");
        reply["usage"]["total_tokens"] = json!(6);
        assert!(!eligible_reply(&reply));
        reply["usage"]["total_tokens"] = json!(5);
        reply["usage"]["prompt_cache_hit_tokens"] = json!(3);
        assert!(!eligible_reply(&reply));
        reply["usage"]
            .as_object_mut()
            .unwrap()
            .remove("prompt_cache_hit_tokens");
        reply["usage"]["prompt_tokens_details"] = json!({"cached_tokens":2});
        assert!(eligible_reply(&reply));
        reply["usage"]["prompt_tokens_details"]["vendor_cache_tokens"] = json!(1);
        assert!(!eligible_reply(&reply));
    }

    #[test]
    fn lookup_hit_is_not_counted_until_served() {
        let cache = cache(2, 1000, 1000);
        let key = Cache::key(&[b"entry"]);
        cache.put(key, &json!({"value":1}));
        assert!(cache.get(&key).is_some());
        assert_eq!(cache.status()["hits"], 0);
        // Dropping a looked-up entry covers auth, routing and durable failures.
        assert!(cache.get(&key).is_some());
        assert_eq!(cache.status()["hits"], 0);
        cache.served();
        assert_eq!(cache.status()["hits"], 1);
        assert_eq!(cache.status()["misses"], 0);
        assert!(cache.get(&Cache::key(&[b"missing"])).is_none());
        assert_eq!(cache.status()["misses"], 1);
    }
}
