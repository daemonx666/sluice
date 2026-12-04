use crate::distributed_traffic::SharedAdmission;
use crate::{
    pricing::{Pricing, SaleScope, UsageTokens},
    traffic::Admission,
    usage_store::{AttemptRecord, DispatchIntent, Store, UsagePermit, UsageRecord},
};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Trace {
    pub id: String,
    pub parent: Option<String>,
    pub span: String,
    pub flags: String,
}

impl Trace {
    pub fn from_headers(headers: &axum::http::HeaderMap) -> Self {
        let mut values = headers.get_all("traceparent").iter();
        let incoming = values.next().and_then(|value| value.to_str().ok());
        let incoming = if values.next().is_none() {
            incoming
        } else {
            None
        };
        let parsed = incoming.and_then(|value| {
            let parts: Vec<_> = value.split('-').collect();
            let hex = |s: &str| {
                s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            };
            if parts.len() != 4
                || parts[0] != "00"
                || parts[1].len() != 32
                || parts[2].len() != 16
                || parts[3].len() != 2
                || !hex(parts[1])
                || !hex(parts[2])
                || !hex(parts[3])
                || parts[1].bytes().all(|b| b == b'0')
                || parts[2].bytes().all(|b| b == b'0')
            {
                return None;
            }
            Some((
                parts[1].to_owned(),
                parts[2].to_owned(),
                parts[3].to_owned(),
            ))
        });
        let (id, parent, flags) = match parsed {
            Some((id, parent, flags)) => (id, Some(parent), flags),
            None => (Uuid::new_v4().simple().to_string(), None, "00".to_owned()),
        };
        Self {
            id,
            parent,
            span: new_span(),
            flags,
        }
    }

    pub fn traceparent(&self, span: &str) -> String {
        format!("00-{}-{}-{}", self.id, span, self.flags)
    }
}

fn new_span() -> String {
    Uuid::new_v4().simple().to_string()[..16].to_owned()
}

pub async fn trace_middleware(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let trace = Trace::from_headers(req.headers());
    let started = Instant::now();
    req.headers_mut().insert(
        "traceparent",
        trace
            .traceparent(&trace.span)
            .parse()
            .expect("generated traceparent"),
    );
    req.headers_mut().remove("tracestate");
    tracing::info!(event="trace_request", trace_id=%trace.id, span_id=%trace.span, parent_span_id=trace.parent.as_deref());
    let mut response = next.run(req).await;
    tracing::info!(event="trace_response_headers_ready", trace_id=%trace.id, span_id=%trace.span,
        parent_span_id=trace.parent.as_deref(), status=response.status().as_u16(),
        duration_ms=started.elapsed().as_millis() as u64);
    response
        .headers_mut()
        .insert("x-trace-id", trace.id.parse().expect("generated trace id"));
    response
}

pub struct Audit {
    pub(crate) catalog: Option<Arc<crate::gateway::CatalogSnapshot>>,
    pub id: String,
    pub trace: Trace,
    pub route_revision: String,
    attempt_span: Option<String>,
    attempt_started: Option<Instant>,
    pub caller: String,
    pub alias: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub attempts: usize,
    dispatch_intent_acknowledged: bool,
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
    cache_write: Option<u64>,
    pricing: Option<Arc<Pricing>>,
    response_cache_hit: bool,
    price_team: Option<String>,
    total: Option<u64>,
    finished: bool,
    pub protocol: crate::capabilities::Protocol,
}

impl Audit {
    pub fn new() -> Self {
        crate::metrics::start();
        Self {
            catalog: None,
            id: Uuid::new_v4().to_string(),
            trace: Trace::from_headers(&axum::http::HeaderMap::new()),
            route_revision: String::new(),
            attempt_span: None,
            attempt_started: None,
            caller: String::new(),
            alias: String::new(),
            upstream: String::new(),
            account: String::new(),
            model: String::new(),
            attempts: 0,
            dispatch_intent_acknowledged: false,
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
            cache_write: None,
            pricing: None,
            response_cache_hit: false,
            price_team: None,
            total: None,
            finished: false,
            protocol: crate::capabilities::Protocol::ChatCompletions,
        }
    }

    pub fn with_headers(headers: &axum::http::HeaderMap) -> Self {
        let mut audit = Self::new();
        audit.trace = Trace::from_headers(headers);
        audit
    }

    pub fn outbound_traceparent(&self) -> String {
        self.trace
            .traceparent(self.attempt_span.as_deref().unwrap_or(&self.trace.span))
    }

    pub fn first_byte(&mut self) {
        self.first_ms
            .get_or_insert_with(|| self.started.elapsed().as_millis() as u64);
    }

    pub fn response_cache_hit(&mut self) {
        self.response_cache_hit = true;
    }

    pub fn usage(&mut self, usage: &Value) {
        if usage.is_object() {
            self.cache_write = usage
                .get("cache_write_input_tokens")
                .and_then(Value::as_u64)
                .or(self.cache_write);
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

    pub fn enable_pricing(&mut self, pricing: Option<Arc<Pricing>>, team: Option<String>) {
        self.pricing = pricing;
        self.price_team = team;
    }

    pub fn reserve_usage(&mut self, permit: UsagePermit) {
        self.usage_permit = Some(permit);
    }

    pub fn require_durable_usage(&mut self) {
        if let Some(permit) = &mut self.usage_permit {
            permit.require_durable();
        }
    }

    pub fn begin_attempt(&mut self) {
        self.dispatch_intent_acknowledged = false;
        self.attempt_span = Some(new_span());
        self.attempt_started = Some(Instant::now());
        tracing::info!(event="trace_attempt_started", trace_id=%self.trace.id, span_id=self.attempt_span.as_deref(),
            parent_span_id=%self.trace.span, request_id=%self.id, route_revision=%self.route_revision, attempt=self.attempts,
            upstream=%self.upstream, model=%self.model, account=%self.account);
        if self.usage_permit.is_some() {
            self.attempt_rows.push(AttemptRecord {
                index: self.attempts,
                upstream: self.upstream.clone(),
                account: self.account.clone(),
                model: self.model.clone(),
                reason: "cancelled".into(),
                status: None,
                dispatched: false,
                confirmed_not_dispatched: false,
                cost: None,
            });
        }
    }

    pub async fn persist_dispatch(
        &mut self,
        store: Option<&Store>,
        issued: Option<crate::auth::IssuedKeyDigest>,
        deadline: tokio::time::Instant,
    ) -> Result<bool, ()> {
        let Some(store) = store.filter(|store| store.postgres_enabled()) else {
            return Ok(true);
        };
        let attempt = self.attempt_rows.last().ok_or(())?;
        let intent = DispatchIntent {
            request_id: self.id.clone(),
            attempt_index: i64::try_from(attempt.index).map_err(|_| ())?,
            caller: self.caller.clone(),
            alias: self.alias.clone(),
            upstream: attempt.upstream.clone(),
            account: attempt.account.clone(),
            model: attempt.model.clone(),
            issued,
        };
        let result = tokio::time::timeout_at(deadline, store.record_dispatch(intent))
            .await
            .map_err(|_| ())?;
        self.dispatch_intent_acknowledged = matches!(result, Ok(true));
        result
    }

    pub(crate) fn confirm_not_dispatched(&mut self) {
        if self.dispatch_intent_acknowledged
            && let Some(attempt) = self.attempt_rows.last_mut()
            && !attempt.dispatched
        {
            attempt.confirmed_not_dispatched = true;
        }
        self.dispatch_intent_acknowledged = false;
    }

    pub fn dispatch_attempt(&mut self) {
        self.dispatch_intent_acknowledged = false;
        self.dispatched_count = self.dispatched_count.saturating_add(1);
        if let Some(attempt) = self.attempt_rows.last_mut() {
            attempt.dispatched = true;
        }
    }

    pub fn attempt(&mut self, reason: &str, status: u16, cooldown: Option<u64>) {
        self.end_attempt(status, reason);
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

    fn end_attempt(&mut self, status: u16, outcome: &str) {
        if let Some(started) = self.attempt_started.take() {
            tracing::info!(event="trace_attempt_completed", trace_id=%self.trace.id,
                span_id=self.attempt_span.as_deref(), parent_span_id=%self.trace.span, request_id=%self.id,
                route_revision=%self.route_revision, attempt=self.attempts, status, outcome, duration_ms=started.elapsed().as_millis() as u64);
        }
    }

    pub fn finish(&mut self, status: u16, outcome: &str) {
        self.record_completion(status, outcome);
    }

    pub async fn finish_durable(&mut self, status: u16, outcome: &str) -> Result<(), ()> {
        let Some(pending) = self.record_completion(status, outcome) else {
            return Ok(());
        };
        tokio::time::timeout(std::time::Duration::from_secs(6), pending)
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?
    }

    fn record_completion(
        &mut self,
        status: u16,
        outcome: &str,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), ()>>> {
        if self.finished {
            return None;
        }
        self.finished = true;
        self.end_attempt(status, outcome);
        if status == 200 {
            self.admission.settle_tokens(self.prompt, self.completion);
            self.shared_admission
                .settle_tokens(self.prompt, self.completion);
        }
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
            let metered = UsageTokens {
                prompt: self.prompt,
                completion: self.completion,
                cached: self.cached,
                cache_write: self.cache_write,
            };
            let charge = if status == 200 {
                pricing.sale(
                    SaleScope {
                        alias: &self.alias,
                        team: self.price_team.as_deref(),
                        upstream: (!self.upstream.is_empty()).then_some(self.upstream.as_str()),
                    },
                    if self.response_cache_hit {
                        UsageTokens {
                            prompt: Some(0),
                            completion: Some(0),
                            cached: Some(0),
                            cache_write: Some(0),
                        }
                    } else {
                        metered
                    },
                )
            } else {
                None
            };
            let last = self.attempt_rows.len();
            for (index, attempt) in self.attempt_rows.iter_mut().enumerate() {
                if attempt.dispatched {
                    let tokens = if index + 1 == last && status == 200 {
                        metered
                    } else {
                        UsageTokens::default()
                    };
                    attempt.cost = pricing.cost(&attempt.upstream, &attempt.model, tokens);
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
            (None, None, self.response_cache_hit.then_some(0))
        };
        let charge = if self.response_cache_hit {
            Some(
                charge
                    .filter(|quote| quote.amount_micros == Some(0))
                    .unwrap_or(crate::pricing::Quote {
                        version: "response-cache-v1".into(),
                        amount_micros: Some(0),
                        tier_min_input_tokens: None,
                        input_micros_per_million: None,
                        cached_input_micros_per_million: None,
                        cache_write_input_micros_per_million: None,
                        output_micros_per_million: None,
                        reason: Some("response_cache_hit".into()),
                        pricing_team: None,
                        pricing_upstream: None,
                    }),
            )
        } else {
            charge
        };
        let completion = self.usage_permit.take().and_then(|permit| {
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
                cache_write_input_tokens: self
                    .cache_write
                    .filter(|tokens| *tokens <= i64::MAX as u64),
                currency,
                charge,
                upstream_cost_micros,
                attempts: std::mem::take(&mut self.attempt_rows),
            })
        });
        tracing::info!(event="request_completed", trace_id=%self.trace.id, span_id=%self.trace.span,
            parent_span_id=self.trace.parent.as_deref(), request_id=%self.id, route_revision=%self.route_revision, caller=%self.caller,
            alias=%self.alias, upstream=%self.upstream, account=%self.account, model=%self.model,
            attempts=self.attempts, protocol=?self.protocol, status, outcome, first_byte_ms=self.first_ms,
            duration_ms=elapsed, prompt_tokens=self.prompt,
            completion_tokens=self.completion, cached_input_tokens=self.cached,
            cache_write_input_tokens=self.cache_write, total_tokens);
        completion
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        self.finish(499, "cancelled");
    }
}

#[cfg(test)]
mod trace_tests {
    use super::*;

    #[test]
    fn validates_traceparent_and_ignores_invalid_or_duplicate_values() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "traceparent",
            "00-12345678901234567890123456789012-1234567890123456-01"
                .parse()
                .unwrap(),
        );
        let trace = Trace::from_headers(&headers);
        assert_eq!(trace.id, "12345678901234567890123456789012");
        assert_eq!(trace.parent.as_deref(), Some("1234567890123456"));
        headers.append(
            "traceparent",
            "00-12345678901234567890123456789012-1234567890123456-01"
                .parse()
                .unwrap(),
        );
        assert!(Trace::from_headers(&headers).parent.is_none());
        headers.insert(
            "traceparent",
            "00-00000000000000000000000000000000-1234567890123456-01"
                .parse()
                .unwrap(),
        );
        assert!(Trace::from_headers(&headers).parent.is_none());
    }
}
