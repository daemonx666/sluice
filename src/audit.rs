use crate::distributed_traffic::SharedAdmission;
use crate::{
    traffic::Admission,
    usage_store::{AttemptRecord, UsagePermit, UsageRecord},
};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

pub struct Audit {
    pub id: String,
    pub caller: String,
    pub alias: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub attempts: usize,
    dispatched_count: usize,
    pub admission: Admission,
    pub shared_admission: SharedAdmission,
    pub shared_order: Option<u64>,
    started: Instant,
    started_at: u64,
    usage_permit: Option<UsagePermit>,
    attempt_rows: Vec<AttemptRecord>,
    first_ms: Option<u64>,
    prompt: Option<u64>,
    completion: Option<u64>,
    cached: Option<u64>,
    unpriced_cache_write: bool,
    pricing: Option<Arc<crate::pricing::Pricing>>,
    total: Option<u64>,
    finished: bool,
    pub protocol: crate::capabilities::Protocol,
}

impl Audit {
    pub fn new() -> Self {
        crate::metrics::start();
        Self {
            id: Uuid::new_v4().to_string(),
            caller: String::new(),
            alias: String::new(),
            upstream: String::new(),
            account: String::new(),
            model: String::new(),
            attempts: 0,
            dispatched_count: 0,
            admission: Admission::default(),
            shared_admission: SharedAdmission::default(),
            shared_order: None,
            started: Instant::now(),
            started_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs()),
            usage_permit: None,
            attempt_rows: Vec::new(),
            first_ms: None,
            prompt: None,
            completion: None,
            cached: None,
            unpriced_cache_write: false,
            pricing: None,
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
            self.unpriced_cache_write |= usage
                .get("cache_write_input_tokens")
                .and_then(Value::as_u64)
                .is_some_and(|tokens| tokens > 0);
            self.prompt = usage
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .filter(|tokens| *tokens <= i64::MAX as u64)
                .or(self.prompt);
            self.completion = usage
                .get("completion_tokens")
                .and_then(Value::as_u64)
                .filter(|tokens| *tokens <= i64::MAX as u64)
                .or(self.completion);
            self.cached = usage
                .get("cached_input_tokens")
                .and_then(Value::as_u64)
                .filter(|tokens| *tokens <= i64::MAX as u64)
                .or(self.cached);
            self.total = usage
                .get("total_tokens")
                .and_then(Value::as_u64)
                .filter(|tokens| *tokens <= i64::MAX as u64)
                .or(self.total);
        }
    }

    pub fn enable_pricing(&mut self, pricing: Option<Arc<crate::pricing::Pricing>>) {
        self.pricing = pricing;
    }

    pub fn reserve_usage(&mut self, permit: UsagePermit) {
        self.usage_permit = Some(permit);
    }

    pub fn begin_attempt(&mut self) {
        if self.usage_permit.is_some() {
            self.attempt_rows.push(AttemptRecord {
                index: self.attempts,
                upstream: self.upstream.clone(),
                account: self.account.clone(),
                model: self.model.clone(),
                reason: "cancelled".into(),
                status: None,
                dispatched: false,
                cost: None,
            });
        }
    }

    pub fn dispatch_attempt(&mut self) {
        self.dispatched_count = self.dispatched_count.saturating_add(1);
        if let Some(attempt) = self.attempt_rows.last_mut() {
            attempt.dispatched = true;
        }
    }

    pub fn attempt(&mut self, reason: &str, status: u16, cooldown: Option<u64>) {
        if let Some(attempt) = self.attempt_rows.last_mut() {
            attempt.reason = reason.into();
            attempt.status = Some(status);
        }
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
        self.shared_admission = SharedAdmission::default();
        let elapsed = self.started.elapsed().as_millis() as u64;
        crate::metrics::finish(
            self.protocol,
            status,
            elapsed,
            self.first_ms,
            self.dispatched_count,
        );
        let total_tokens = self
            .total
            .or_else(|| self.prompt?.checked_add(self.completion?))
            .filter(|tokens| *tokens <= i64::MAX as u64);
        let (currency, charge, upstream_cost_micros) = if let Some(pricing) = &self.pricing {
            // The price table has a cache-read rate. AWS cache writes can have a separate rate.
            let quote_for_success = |mut quote: crate::pricing::Quote| {
                if self.unpriced_cache_write {
                    quote.amount_micros = None;
                    quote.reason = Some("unpriced_cache_write_tokens".into());
                }
                quote
            };
            let charge = if status == 200 {
                pricing
                    .sale(&self.alias, self.prompt, self.completion, self.cached)
                    .map(quote_for_success)
            } else {
                None
            };
            let last = self.attempt_rows.len();
            for (index, attempt) in self.attempt_rows.iter_mut().enumerate() {
                if attempt.dispatched {
                    let final_success = index + 1 == last && status == 200;
                    let (prompt, output, cached) = if final_success {
                        (self.prompt, self.completion, self.cached)
                    } else {
                        (None, None, None)
                    };
                    attempt.cost = pricing
                        .cost(&attempt.upstream, &attempt.model, prompt, output, cached)
                        .map(|quote| {
                            if final_success {
                                quote_for_success(quote)
                            } else {
                                quote
                            }
                        });
                }
            }
            let cost = self
                .attempt_rows
                .iter()
                .filter(|attempt| attempt.dispatched)
                .try_fold(0u64, |sum, attempt| {
                    sum.checked_add(attempt.cost.as_ref()?.amount_micros?)
                })
                .filter(|amount| *amount <= i64::MAX as u64);
            (Some(pricing.currency.clone()), charge, cost)
        } else {
            (None, None, None)
        };
        if let Some(permit) = self.usage_permit.take() {
            permit.send(UsageRecord {
                request_id: self.id.clone(),
                caller: self.caller.clone(),
                alias: self.alias.clone(),
                protocol: self.protocol.name().into(),
                outcome: outcome.into(),
                upstream: self.upstream.clone(),
                account: self.account.clone(),
                model: self.model.clone(),
                status,
                started_at: self.started_at,
                duration_ms: elapsed,
                first_byte_ms: self.first_ms,
                prompt_tokens: self.prompt,
                completion_tokens: self.completion,
                total_tokens,
                cached_input_tokens: self.cached,
                currency,
                charge,
                upstream_cost_micros,
                attempts: std::mem::take(&mut self.attempt_rows),
            });
        }
        tracing::info!(event="request_completed", request_id=%self.id, caller=%self.caller,
            alias=%self.alias, upstream=%self.upstream, account=%self.account, model=%self.model,
            attempts=self.attempts, protocol=?self.protocol, status, outcome, first_byte_ms=self.first_ms,
            duration_ms=elapsed, prompt_tokens=self.prompt,
            completion_tokens=self.completion, total_tokens);
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        self.finish(499, "cancelled");
    }
}
