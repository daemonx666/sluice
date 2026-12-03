use crate::traffic::Admission;
use serde_json::Value;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub struct Audit {
    pub id: String,
    pub caller: String,
    pub alias: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub attempts: usize,
    pub admission: Admission,
    started: Instant,
    first_ms: Option<u64>,
    prompt: Option<u64>,
    completion: Option<u64>,
    total: Option<u64>,
    finished: bool,
    pub protocol: crate::capabilities::Protocol,
}

impl Audit {
    pub fn new() -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            caller: String::new(),
            alias: String::new(),
            upstream: String::new(),
            account: String::new(),
            model: String::new(),
            attempts: 0,
            admission: Admission::default(),
            started: Instant::now(),
            first_ms: None,
            prompt: None,
            completion: None,
            total: None,
            finished: false,
            protocol: crate::capabilities::Protocol::ChatCompletions,
        }
    }

    pub fn first_byte(&mut self) {
        self.first_ms
            .get_or_insert_with(|| self.started.elapsed().as_millis() as u64);
    }

    pub fn usage(&mut self, usage: &Value) {
        if usage.is_object() {
            self.prompt = usage
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .or(self.prompt);
            self.completion = usage
                .get("completion_tokens")
                .and_then(Value::as_u64)
                .or(self.completion);
            self.total = usage
                .get("total_tokens")
                .and_then(Value::as_u64)
                .or(self.total);
        }
    }

    pub fn attempt(&self, reason: &str, status: u16, cooldown: Option<u64>) {
        let restore_at = cooldown.and_then(|secs| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_secs()
                .checked_add(secs)
        });
        tracing::info!(event="upstream_attempt", request_id=%self.id, caller=%self.caller,
            alias=%self.alias, upstream=%self.upstream, model=%self.model, account=%self.account,
            attempt=self.attempts, reason, status, cooldown_seconds=cooldown, resume_unix=restore_at);
    }

    pub fn finish(&mut self, status: u16, outcome: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.admission = Admission::default();
        tracing::info!(event="request_completed", request_id=%self.id, caller=%self.caller,
            alias=%self.alias, upstream=%self.upstream, account=%self.account, model=%self.model,
            attempts=self.attempts, protocol=?self.protocol, status, outcome, first_byte_ms=self.first_ms,
            duration_ms=self.started.elapsed().as_millis() as u64, prompt_tokens=self.prompt,
            completion_tokens=self.completion, total_tokens=self.total.or_else(|| self.prompt?.checked_add(self.completion?)));
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        self.finish(499, "cancelled");
    }
}
