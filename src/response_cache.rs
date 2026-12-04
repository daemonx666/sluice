use serde::{Deserialize, Serialize};
pub mod protocol;
pub mod stream_protocol;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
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
const ENTRY_OVERHEAD: usize = 256;
const RECORDING_OVERHEAD: usize = 2048;
struct Entry {
    data: Vec<u8>,
    stream: bool,
    expires: Instant,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<Key, Entry>,
    expiry: BTreeSet<(Instant, Key)>,
    bytes: usize,
    pending_bytes: usize,
    pending_entries: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl State {
    fn remove(&mut self, key: &Key) {
        if let Some(entry) = self.entries.remove(key) {
            self.expiry.remove(&(entry.expires, *key));
            self.bytes -= entry.data.capacity() + ENTRY_OVERHEAD;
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
    state: Arc<Mutex<State>>,
}

/// A stream reserves its entire maximum allocation before recording starts.
/// The reservation stays charged until it is either committed or dropped.
pub struct Recording {
    state: Arc<Mutex<State>>,
    data: Vec<u8>,
    reserved: usize,
    limit: usize,
    max_entries: usize,
    ttl: Duration,
}

pub struct ReplayLease {
    state: Arc<Mutex<State>>,
    reserved: usize,
}

/// Fields drop in declaration order: the copy goes away before its budget lease.
pub(crate) struct Guarded<T> {
    data: T,
    lease: Arc<ReplayLease>,
}

impl<T> Guarded<T> {
    pub(crate) fn new(data: T, lease: Arc<ReplayLease>) -> Self {
        Self { data, lease }
    }
    pub(crate) fn lease(&self) -> Arc<ReplayLease> {
        Arc::clone(&self.lease)
    }
    pub(crate) fn data_mut(&mut self) -> &mut T {
        &mut self.data
    }
}

impl<T> std::ops::Deref for Guarded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.data
    }
}

impl<T> std::ops::DerefMut for Guarded<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.data
    }
}

impl Drop for ReplayLease {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.pending_bytes -= self.reserved;
    }
}

impl Recording {
    pub fn append(&mut self, event: &[u8]) -> bool {
        let Some(length) = u32::try_from(event.len()).ok() else {
            return false;
        };
        let Some(needed) = self
            .data
            .len()
            .checked_add(4)
            .and_then(|n| n.checked_add(event.len()))
        else {
            return false;
        };
        if needed > self.limit {
            return false;
        }
        self.data.extend_from_slice(&length.to_be_bytes());
        self.data.extend_from_slice(event);
        true
    }

    pub fn commit(self, key: Key) {
        self.commit_kind(key, true);
    }

    fn commit_kind(mut self, key: Key, stream: bool) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        state.remove(&key);
        while state.entries.len() >= self.max_entries {
            let Some((_, oldest)) = state.expiry.first().copied() else {
                break;
            };
            state.remove(&oldest);
            state.evictions = state.evictions.saturating_add(1);
            crate::metrics::response_cache_event("evict");
        }
        let expires = Instant::now() + self.ttl;
        state.pending_bytes -= self.reserved;
        state.pending_entries -= 1;
        state.bytes += self.data.capacity() + ENTRY_OVERHEAD;
        self.reserved = 0;
        state.entries.insert(
            key,
            Entry {
                data: std::mem::take(&mut self.data),
                stream,
                expires,
            },
        );
        state.expiry.insert((expires, key));
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        if self.reserved != 0 {
            drop(std::mem::take(&mut self.data));
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.pending_bytes -= self.reserved;
            state.pending_entries -= 1;
        }
    }
}

impl Cache {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            state: Arc::new(Mutex::new(State::default())),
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

    pub fn request_hash(value: &Value) -> Option<Key> {
        struct HashWriter(Sha256);
        impl std::io::Write for HashWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.update(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut writer = HashWriter(Sha256::new());
        serde_json::to_writer(&mut writer, value).ok()?;
        Some(writer.0.finalize().into())
    }

    fn reserve(&self, limit: usize, evict: bool) -> Option<Recording> {
        let reserved = limit
            .checked_add(ENTRY_OVERHEAD)?
            .checked_add(RECORDING_OVERHEAD)?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        if state.pending_entries >= self.config.max_entries
            || state.pending_bytes.checked_add(reserved)? > self.config.max_total_bytes
        {
            return None;
        }
        while evict
            && (state.entries.len() + state.pending_entries >= self.config.max_entries
                || state
                    .bytes
                    .checked_add(state.pending_bytes)?
                    .checked_add(reserved)?
                    > self.config.max_total_bytes)
        {
            let Some((_, oldest)) = state.expiry.first().copied() else {
                break;
            };
            state.remove(&oldest);
            state.evictions = state.evictions.saturating_add(1);
            crate::metrics::response_cache_event("evict");
        }
        if state.entries.len() + state.pending_entries >= self.config.max_entries
            || state
                .bytes
                .checked_add(state.pending_bytes)?
                .checked_add(reserved)?
                > self.config.max_total_bytes
        {
            return None;
        }
        state.pending_bytes += reserved;
        state.pending_entries += 1;
        drop(state);
        Some(Recording {
            state: Arc::clone(&self.state),
            data: Vec::with_capacity(limit),
            reserved,
            limit,
            max_entries: self.config.max_entries,
            ttl: Duration::from_secs(self.config.ttl_secs),
        })
    }

    pub fn record(&self) -> Option<Recording> {
        self.reserve(self.config.max_entry_bytes, true)
    }

    #[cfg(test)]
    pub fn get(&self, key: &Key) -> Option<Value> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .entries
            .get(key)
            .is_some_and(|entry| entry.expires <= Instant::now())
        {
            state.remove(key);
        }
        let value = state
            .entries
            .get(key)
            .filter(|entry| !entry.stream)
            .and_then(|entry| serde_json::from_slice(&entry.data).ok());
        drop(state);
        if value.is_none() {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.misses = state.misses.saturating_add(1);
            crate::metrics::response_cache_event("miss");
        }
        value
    }

    pub(crate) fn get_guarded(&self, key: &Key) -> Option<Guarded<Value>> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        let reserved = state
            .entries
            .get(key)
            .filter(|entry| !entry.stream)
            .and_then(|entry| {
                // A conservative bound includes the JSON tree, fresh identifiers and
                // the serialized response body while the client is consuming it.
                let reserved = entry.data.len().checked_mul(64)?.checked_add(1024)?;
                if state
                    .bytes
                    .checked_add(state.pending_bytes)?
                    .checked_add(reserved)?
                    > self.config.max_total_bytes
                {
                    return None;
                }
                Some(reserved)
            });
        if let Some(reserved) = reserved {
            state.pending_bytes += reserved;
            if let Some(value) = state
                .entries
                .get(key)
                .and_then(|entry| serde_json::from_slice(&entry.data).ok())
            {
                return Some(Guarded::new(
                    value,
                    Arc::new(ReplayLease {
                        state: Arc::clone(&self.state),
                        reserved,
                    }),
                ));
            }
            state.pending_bytes -= reserved;
        }
        state.misses = state.misses.saturating_add(1);
        crate::metrics::response_cache_event("miss");
        None
    }

    pub(crate) fn get_stream_guarded(&self, key: &Key) -> Option<Guarded<Vec<u8>>> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        let reserved = state
            .entries
            .get(key)
            .filter(|entry| entry.stream)
            .and_then(|entry| {
                let reserved = entry.data.len().checked_mul(64)?.checked_add(1024)?;
                (state
                    .bytes
                    .checked_add(state.pending_bytes)?
                    .checked_add(reserved)?
                    <= self.config.max_total_bytes)
                    .then_some(reserved)
            });
        if let Some(reserved) = reserved {
            state.pending_bytes += reserved;
            let bytes = state
                .entries
                .get(key)
                .expect("entry held by lock")
                .data
                .as_slice()
                .to_vec();
            return Some(Guarded::new(
                bytes,
                Arc::new(ReplayLease {
                    state: Arc::clone(&self.state),
                    reserved,
                }),
            ));
        }
        state.misses = state.misses.saturating_add(1);
        crate::metrics::response_cache_event("miss");
        None
    }

    pub fn served(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.hits = state.hits.saturating_add(1);
        crate::metrics::response_cache_event("hit");
    }

    pub fn put(&self, key: Key, value: &Value) {
        struct Count(usize);
        impl std::io::Write for Count {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 = self
                    .0
                    .checked_add(bytes.len())
                    .ok_or_else(|| std::io::Error::other("response too large"))?;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut count = Count(0);
        if serde_json::to_writer(&mut count, value).is_err() {
            return;
        }
        if count.0 > self.config.max_entry_bytes || count.0 > self.config.max_total_bytes {
            return;
        }
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        let Some(mut recording) = self.reserve(count.0, true) else {
            return;
        };
        if serde_json::to_writer(&mut recording.data, value).is_ok() {
            recording.commit_kind(key, false);
        }
    }

    pub fn status(&self) -> Value {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expire();
        serde_json::json!({"config":self.config,"entries":state.entries.len(),"bytes":state.bytes,"pending_bytes":state.pending_bytes,"pending_entries":state.pending_entries,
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
    if object.contains_key("reasoning_effort")
        || object
            .get("logprobs")
            .is_some_and(|v| v != &Value::Bool(false))
        || object.contains_key("top_logprobs")
        || object.get("response_format").is_some_and(|v| {
            v.as_object().is_none_or(|o| {
                o.len() != 1 || o.get("type").and_then(Value::as_str) != Some("text")
            })
        })
        || object.get("stream_options").is_some_and(|v| {
            v.as_object().is_none_or(|o| {
                o.iter()
                    .any(|(k, v)| k != "include_usage" || !v.is_boolean())
            })
        })
    {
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
                    ) && message.get("content").is_some_and(|content| {
                        content.is_string()
                            || content.as_array().is_some_and(|parts| {
                                !parts.is_empty()
                                    && parts.iter().all(|part| {
                                        protocol::fields(part, &["type", "text"])
                                            && part.get("type").and_then(Value::as_str)
                                                == Some("text")
                                            && part.get("text").is_some_and(Value::is_string)
                                    })
                            })
                    }) && message
                        .keys()
                        .all(|key| matches!(key.as_str(), "role" | "content" | "name"))
                })
        })
}

pub fn eligible_reply(value: &Value) -> bool {
    if !protocol::fields(
        value,
        &[
            "id",
            "object",
            "created",
            "model",
            "choices",
            "usage",
            "system_fingerprint",
            "service_tier",
        ],
    ) {
        return false;
    }
    if !protocol::valid_id(value.get("id")) {
        return false;
    }
    let choices = value.get("choices").and_then(Value::as_array);
    let valid_choices = choices.is_some_and(|choices| {
        choices.len() == 1
            && choices.iter().all(|choice| {
                protocol::fields(choice, &["index", "finish_reason", "message", "logprobs"])
                    && choice.get("logprobs").is_none_or(Value::is_null)
                    && choice.get("finish_reason").and_then(Value::as_str) == Some("stop")
                    && choice.get("message").is_some_and(|message| {
                        protocol::fields(message, &["role", "content", "refusal"])
                            && message.get("refusal").is_none_or(Value::is_null)
                    })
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
            if details
                .iter()
                .any(|(key, value)| key != "cached_tokens" && value.as_u64() != Some(0))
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
    fn pending_recordings_are_bounded_and_release_on_drop() {
        let allocation = 12 + ENTRY_OVERHEAD + RECORDING_OVERHEAD;
        let cache = cache(4, 2 * allocation, 12);
        let mut first = cache.record().unwrap();
        let second = cache.record().unwrap();
        assert_eq!(cache.status()["pending_bytes"], 2 * allocation);
        assert!(cache.record().is_none());
        assert!(first.append(b"12345678"));
        assert!(!first.append(b"x"));
        drop(second);
        assert_eq!(cache.status()["pending_bytes"], allocation);
        first.commit(Cache::key(&[b"stream"]));
        assert_eq!(cache.status()["pending_bytes"], 0);
        assert_eq!(cache.status()["bytes"], 12 + ENTRY_OVERHEAD);
        assert_eq!(cache.status()["pending_entries"], 0);
    }

    #[test]
    fn replay_reservation_is_released_after_drop() {
        let cache = cache(2, 20_000, 2000);
        let key = Cache::key(&[b"replay"]);
        cache.put(key, &json!({"content":"ok"}));
        let value = cache.get_guarded(&key).unwrap();
        assert_eq!(value["content"], "ok");
        assert!(cache.status()["pending_bytes"].as_u64().unwrap() > 0);
        drop(value);
        assert_eq!(cache.status()["pending_bytes"], 0);
    }

    #[test]
    fn guarded_value_drops_before_replay_budget() {
        struct Probe(Arc<Cache>);
        impl Drop for Probe {
            fn drop(&mut self) {
                assert!(self.0.status()["pending_bytes"].as_u64().unwrap() > 0);
            }
        }
        let cache = Arc::new(cache(2, 20_000, 2000));
        let key = Cache::key(&[b"drop-order"]);
        cache.put(key, &json!({"content":"ok"}));
        let value = cache.get_guarded(&key).unwrap();
        let probe = Guarded::new(Probe(Arc::clone(&cache)), value.lease());
        drop(value);
        drop(probe);
        assert_eq!(cache.status()["pending_bytes"], 0);
    }

    #[test]
    fn pending_recordings_obey_entry_limit() {
        let cache = cache(1, 100_000, 2000);
        let recording = cache.record().unwrap();
        assert!(cache.record().is_none());
        drop(recording);
        assert!(cache.record().is_some());
    }

    #[test]
    fn stream_replay_copy_remains_charged_until_drop() {
        let cache = cache(2, 20_000, 1000);
        let key = Cache::key(&[b"stream-replay"]);
        let mut recording = cache.record().unwrap();
        assert!(recording.append(b"data: {}\n\n"));
        recording.commit(key);
        let data = cache.get_stream_guarded(&key).unwrap();
        assert_eq!(
            u32::from_be_bytes(data[..4].try_into().unwrap()) as usize,
            data.len() - 4
        );
        assert!(cache.status()["pending_bytes"].as_u64().unwrap() > data.len() as u64);
        drop(data);
        assert_eq!(cache.status()["pending_bytes"], 0);
    }

    #[test]
    fn enforces_entries_bytes_expiry_and_replacement() {
        let cache = cache(2, 2 * ENTRY_OVERHEAD + RECORDING_OVERHEAD + 12, 6);
        let a = Cache::key(&[b"a"]);
        let b = Cache::key(&[b"b"]);
        let c = Cache::key(&[b"c"]);
        cache.put(a, &json!("a"));
        cache.put(a, &json!("bb"));
        assert_eq!(cache.status()["entries"], 1);
        assert_eq!(cache.status()["bytes"], 4 + ENTRY_OVERHEAD);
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
        assert_eq!(cache.status()["bytes"], 5 + ENTRY_OVERHEAD);
    }

    #[test]
    fn concurrent_replacements_keep_accounting_bounded() {
        let total = 3 * (ENTRY_OVERHEAD + 20) + RECORDING_OVERHEAD;
        let cache = Arc::new(cache(3, total, 20));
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
        assert!(state.entries.len() <= 3 && state.bytes <= total);
        assert_eq!(
            state.bytes,
            state
                .entries
                .values()
                .map(|entry| entry.data.capacity() + ENTRY_OVERHEAD)
                .sum::<usize>()
        );
        assert_eq!(state.expiry.len(), state.entries.len());
        for (key, entry) in &state.entries {
            assert!(state.expiry.contains(&(entry.expires, *key)));
        }
    }

    #[test]
    fn large_eviction_and_replacement_keep_index_consistent() {
        let cache = cache(2_000, 300_000, 280_000);
        for i in 0u32..1_000 {
            let key = Cache::key(&[&i.to_be_bytes()]);
            cache.put(key, &json!("x"));
            cache.put(key, &json!("yy"));
        }
        let large = Cache::key(&[b"large"]);
        cache.put(large, &json!("z".repeat(80_000)));
        let state = cache.state.lock().unwrap();
        assert!(state.entries.contains_key(&large));
        assert!(state.evictions > 0);
        assert!(state.bytes <= 300_000);
        assert_eq!(state.expiry.len(), state.entries.len());
        for (key, entry) in &state.entries {
            assert!(state.expiry.contains(&(entry.expires, *key)));
        }
        assert_eq!(
            state.bytes,
            state
                .entries
                .values()
                .map(|entry| entry.data.capacity() + ENTRY_OVERHEAD)
                .sum::<usize>()
        );
    }

    #[test]
    fn rejects_tools_media_incomplete_and_missing_usage() {
        let request = json!({"model":"chat","messages":[{"role":"user","content":"hello"}]});
        assert!(eligible_request(&request));
        let mut blocks = request.clone();
        blocks["messages"][0]["content"] = json!([{"type":"text","text":"hello"}]);
        assert!(eligible_request(&blocks));
        blocks["messages"][0]["content"][0]["cache_control"] = json!({"type":"ephemeral"});
        assert!(!eligible_request(&blocks));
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
        let mut reply = json!({"id":"chat_test","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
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
        let cache = cache(2, 10_000, 1000);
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
