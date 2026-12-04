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

#[derive(Clone, Copy, Debug)]
pub(crate) struct TerminalUsage {
    pub input: u64,
    pub output: u64,
    pub total: u64,
    pub cached: Option<u64>,
    pub cache_write: Option<u64>,
}

pub(crate) fn validated_usage(usage: &Value) -> Option<TerminalUsage> {
    let number = |key: &str| {
        usage
            .get(key)
            .and_then(Value::as_u64)
            .filter(|v| *v <= i64::MAX as u64)
    };
    let input = number("prompt_tokens")?;
    let output = number("completion_tokens")?;
    let total = input
        .checked_add(output)
        .filter(|v| *v <= i64::MAX as u64)?;
    if usage
        .get("total_tokens")
        .is_some_and(|v| v.as_u64() != Some(total))
    {
        return None;
    }
    let optional = |key: &str| -> Result<Option<u64>, ()> {
        usage
            .get(key)
            .map(|v| v.as_u64().filter(|n| *n <= i64::MAX as u64).ok_or(()))
            .transpose()
    };
    let cached = optional("cached_input_tokens").ok()?;
    let cache_write = optional("cache_write_input_tokens").ok()?;
    if cached
        .unwrap_or(0)
        .checked_add(cache_write.unwrap_or(0))
        .is_none_or(|n| n > input)
    {
        return None;
    }
    Some(TerminalUsage {
        input,
        output,
        total,
        cached,
        cache_write,
    })
}

pub(crate) fn validated_websocket_usage(raw: &Value) -> Option<TerminalUsage> {
    let object = raw.as_object()?;
    let mut normalized = serde_json::Map::new();
    for (source, target) in [
        ("input_tokens", "prompt_tokens"),
        ("output_tokens", "completion_tokens"),
        ("total_tokens", "total_tokens"),
        ("cache_write_input_tokens", "cache_write_input_tokens"),
    ] {
        if let Some(value) = object.get(source) {
            normalized.insert(target.into(), value.clone());
        }
    }
    let mut cached: Option<&Value> = None;
    for field in ["input_token_details", "input_tokens_details"] {
        if let Some(details) = object.get(field).filter(|value| !value.is_null()) {
            let details = details.as_object()?;
            if let Some(value) = details.get("cached_tokens") {
                if cached.is_some_and(|old| old != value) {
                    return None;
                }
                cached = Some(value);
            }
        }
    }
    if let Some(value) = object.get("cached_input_tokens") {
        if cached.is_some_and(|old| old != value) {
            return None;
        }
        cached = Some(value);
    }
    if let Some(value) = cached {
        normalized.insert("cached_input_tokens".into(), value.clone());
    }
    validated_usage(&Value::Object(normalized))
}

#[derive(Clone)]
pub struct Trace {
    pub id: String,
    pub parent: Option<String>,
    pub span: String,
    pub flags: String,
    pub state: Option<String>,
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
        let state = parent.as_ref().and_then(|_| parse_tracestate(headers));
        Self {
            id,
            parent,
            span: new_span(),
            flags,
            state,
        }
    }

    pub fn traceparent(&self, span: &str) -> String {
        format!("00-{}-{}-{}", self.id, span, self.flags)
    }

    fn child(&self, span: String) -> Self {
        Self {
            id: self.id.clone(),
            parent: Some(self.span.clone()),
            span,
            flags: self.flags.clone(),
            state: self.state.clone(),
        }
    }
}

fn parse_tracestate(headers: &axum::http::HeaderMap) -> Option<String> {
    let mut keys = std::collections::HashSet::new();
    let mut members = Vec::new();
    for header in headers.get_all("tracestate") {
        let value = header.to_str().ok()?;
        for member in value.split(',') {
            let member = member.trim_matches([' ', '\t']);
            if member.is_empty() {
                continue;
            }
            let (key, value) = member.split_once('=')?;
            let valid_chars = |s: &str| {
                s.bytes().all(|b| {
                    b.is_ascii_lowercase()
                        || b.is_ascii_digit()
                        || matches!(b, b'_' | b'-' | b'*' | b'/')
                })
            };
            let valid_first = |s: &str, digits: bool| {
                s.as_bytes()
                    .first()
                    .is_some_and(|b| b.is_ascii_lowercase() || (digits && b.is_ascii_digit()))
            };
            let valid_key = match key.split_once('@') {
                Some((tenant, system)) => {
                    tenant.len() <= 241
                        && system.len() <= 14
                        && valid_first(tenant, true)
                        && valid_first(system, false)
                        && valid_chars(tenant)
                        && valid_chars(system)
                }
                None => key.len() <= 256 && valid_first(key, false) && valid_chars(key),
            };
            if !valid_key
                || value.is_empty()
                || value.len() > 256
                || !value
                    .bytes()
                    .all(|b| (0x20..=0x7e).contains(&b) && b != b',' && b != b'=')
                || value.ends_with(' ')
                || !keys.insert(key.to_owned())
                || keys.len() > 32
            {
                return None;
            }
            members.push(member);
        }
    }
    if members.is_empty() {
        None
    } else {
        Some(members.join(","))
    }
}

tokio::task_local! { static EXPORTER: Option<crate::telemetry::Exporter>; }

struct ServerSpan(Option<crate::telemetry::Span>);
impl Drop for ServerSpan {
    fn drop(&mut self) {
        if let Some(span) = self.0.take() {
            span.end(vec![("outcome", "cancelled".into())], None, true);
        }
    }
}

fn new_span() -> String {
    Uuid::new_v4().simple().to_string()[..16].to_owned()
}

pub async fn trace_middleware(
    axum::extract::State(g): axum::extract::State<Arc<crate::gateway::Gateway>>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut trace = Trace::from_headers(req.headers());
    let exporter = g.telemetry.clone();
    if trace.parent.is_none()
        && let Some(exporter) = &exporter
    {
        let sample =
            u64::from_str_radix(&trace.id[..16], 16).unwrap_or(0) as f64 / (u64::MAX as f64);
        trace.flags = if exporter.ratio >= 1.0 || (exporter.ratio > 0.0 && sample < exporter.ratio)
        {
            "01"
        } else {
            "00"
        }
        .into();
    }
    let started = Instant::now();
    let mut server = ServerSpan(
        exporter
            .clone()
            .and_then(|e| crate::telemetry::Span::start(e, trace.clone(), "http.server", 2)),
    );
    req.headers_mut().insert(
        "traceparent",
        trace
            .traceparent(&trace.span)
            .parse()
            .expect("generated traceparent"),
    );
    req.headers_mut().remove("tracestate");
    if let Some(state) = &trace.state {
        req.headers_mut()
            .insert("tracestate", state.parse().expect("validated tracestate"));
    }
    tracing::info!(event="trace_request", trace_id=%trace.id, span_id=%trace.span, parent_span_id=trace.parent.as_deref());
    let mut response = EXPORTER.scope(exporter, next.run(req)).await;
    if let Some(span) = server.0.take() {
        span.end(
            vec![("status", response.status().as_u16().to_string())],
            Some(response.status().as_u16()),
            false,
        );
    }
    tracing::info!(event="trace_response_headers_ready", trace_id=%trace.id, span_id=%trace.span,
        parent_span_id=trace.parent.as_deref(), status=response.status().as_u16(),
        duration_ms=started.elapsed().as_millis() as u64);
    response
        .headers_mut()
        .insert("x-trace-id", trace.id.parse().expect("generated trace id"));
    response
}

pub struct Audit {
    pub(crate) scheduler_guard: Option<crate::scheduler::Guard>,
    pub(crate) catalog: Option<Arc<crate::gateway::CatalogSnapshot>>,
    pub id: String,
    pub trace: Trace,
    pub route_revision: String,
    attempt_span: Option<String>,
    attempt_started: Option<Instant>,
    telemetry_span: Option<crate::telemetry::Span>,
    telemetry_attempt: Option<crate::telemetry::Span>,
    telemetry: Option<crate::telemetry::Exporter>,
    pub caller: String,
    pub alias: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub attempts: usize,
    dispatch_intent_acknowledged: bool,
    dispatched_count: usize,
    current_attempt_dispatched: bool,
    validated_terminal_usage: bool,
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
    financial_usage_unknown: Option<&'static str>,
    price_team: Option<String>,
    total: Option<u64>,
    finished: bool,
    pub protocol: crate::capabilities::Protocol,
}

pub(crate) struct ReplayAdmissions {
    _local: Admission,
    _shared: SharedAdmission,
}

impl Audit {
    pub fn new() -> Self {
        crate::metrics::start();
        Self {
            scheduler_guard: None,
            catalog: None,
            id: Uuid::new_v4().to_string(),
            trace: Trace::from_headers(&axum::http::HeaderMap::new()),
            route_revision: String::new(),
            attempt_span: None,
            attempt_started: None,
            telemetry_span: None,
            telemetry_attempt: None,
            telemetry: None,
            caller: String::new(),
            alias: String::new(),
            upstream: String::new(),
            account: String::new(),
            model: String::new(),
            attempts: 0,
            dispatch_intent_acknowledged: false,
            dispatched_count: 0,
            current_attempt_dispatched: false,
            validated_terminal_usage: false,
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
            financial_usage_unknown: None,
            price_team: None,
            total: None,
            finished: false,
            protocol: crate::capabilities::Protocol::ChatCompletions,
        }
    }

    pub fn with_headers(headers: &axum::http::HeaderMap) -> Self {
        let mut audit = Self::new();
        audit.trace = Trace::from_headers(headers);
        audit.telemetry = EXPORTER.try_with(Clone::clone).ok().flatten();
        audit.telemetry_span = audit.telemetry.clone().and_then(|e| {
            crate::telemetry::Span::start(e, audit.trace.clone(), "gateway.request", 1)
        });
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
            let update = |previous, key| match usage.get(key) {
                None => previous,
                Some(value) => value.as_u64().filter(|tokens| *tokens <= i64::MAX as u64),
            };
            self.cache_write = update(self.cache_write, "cache_write_input_tokens");
            self.prompt = update(self.prompt, "prompt_tokens");
            self.completion = update(self.completion, "completion_tokens");
            self.cached = update(self.cached, "cached_input_tokens");
            self.total = update(self.total, "total_tokens");
        }
    }

    pub(crate) fn mark_financial_usage_unknown(&mut self, reason: &'static str) {
        self.financial_usage_unknown.get_or_insert(reason);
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

    pub(crate) fn take_replay_admissions(&mut self) -> ReplayAdmissions {
        self.admission.settle_tokens(self.prompt, self.completion);
        self.shared_admission
            .settle_tokens(self.prompt, self.completion);
        ReplayAdmissions {
            _local: std::mem::take(&mut self.admission),
            _shared: std::mem::take(&mut self.shared_admission),
        }
    }

    pub fn begin_attempt(&mut self) {
        self.dispatch_intent_acknowledged = false;
        self.current_attempt_dispatched = false;
        self.validated_terminal_usage = false;
        self.attempt_span = Some(new_span());
        self.attempt_started = Some(Instant::now());
        self.telemetry_attempt = self.telemetry.clone().and_then(|e| {
            crate::telemetry::Span::start(
                e,
                self.trace
                    .child(self.attempt_span.clone().expect("attempt span")),
                "upstream.attempt",
                3,
            )
        });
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
        if let Some(guard) = &mut self.scheduler_guard {
            guard.dispatch();
        }
        self.dispatch_intent_acknowledged = false;
        self.dispatched_count = self.dispatched_count.saturating_add(1);
        self.current_attempt_dispatched = true;
        if let Some(attempt) = self.attempt_rows.last_mut() {
            attempt.dispatched = true;
        }
    }

    pub fn attempt(&mut self, reason: &str, status: u16, cooldown: Option<u64>) {
        if !matches!(reason, "accepted" | "realtime_connected") {
            if (matches!(
                reason,
                "connect_failed" | "upstream_transport_error" | "upstream_timeout"
            ) || (reason == "upstream_rejected" && status >= 500))
                && let Some(guard) = &mut self.scheduler_guard
            {
                guard.failure();
            }
            self.scheduler_guard.take();
        }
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

    pub(crate) fn first_content(&mut self) {
        if let Some(guard) = &mut self.scheduler_guard {
            guard.first_content();
        }
    }

    /// Accept only a complete, protocol-validated terminal observation for this attempt.
    pub(crate) fn validated_terminal_usage(&mut self, usage: &Value) {
        if !self.current_attempt_dispatched
            || self.attempt_rows.last().is_some_and(|row| !row.dispatched)
        {
            return;
        }
        let Some(valid) = validated_usage(usage) else {
            return;
        };
        self.prompt = Some(valid.input);
        self.completion = Some(valid.output);
        self.total = Some(valid.total);
        self.cached = valid.cached;
        self.cache_write = valid.cache_write;
        self.validated_terminal_usage = true;
    }

    pub(crate) fn suppress_upstream_penalty(&mut self) {
        if let Some(guard) = &mut self.scheduler_guard {
            guard.suppress_failure();
        }
    }

    fn end_attempt(&mut self, status: u16, outcome: &str) {
        if let Some(span) = self.telemetry_attempt.take() {
            span.end(
                vec![
                    ("protocol", self.protocol.name().into()),
                    ("alias", self.alias.clone()),
                    ("upstream", self.upstream.clone()),
                    ("model", self.model.clone()),
                    ("revision", self.route_revision.clone()),
                    ("attempt", self.attempts.to_string()),
                    ("status", status.to_string()),
                    ("outcome", outcome.to_owned()),
                ],
                Some(status),
                outcome == "cancelled",
            );
        }
        if let Some(started) = self.attempt_started.take() {
            tracing::info!(event="trace_attempt_completed", trace_id=%self.trace.id,
                span_id=self.attempt_span.as_deref(), parent_span_id=%self.trace.span, request_id=%self.id,
                route_revision=%self.route_revision, attempt=self.attempts, status, outcome, duration_ms=started.elapsed().as_millis() as u64);
        }
    }

    pub fn finish(&mut self, status: u16, outcome: &str) {
        if !self.finished {
            self.record_completion(status, outcome);
            self.end_telemetry(status, outcome);
        }
    }

    pub async fn finish_durable(&mut self, status: u16, outcome: &str) -> Result<(), ()> {
        if self.finished {
            return Ok(());
        }
        let Some(pending) = self.record_completion(status, outcome) else {
            self.end_telemetry(status, outcome);
            return Ok(());
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(6), pending)
            .await
            .map_err(|_| ())
            .and_then(|result| result.map_err(|_| ()))
            .and_then(|result| result);
        if result.is_ok() {
            self.end_telemetry(status, outcome);
        } else {
            self.end_telemetry(503, "usage_commit_failed");
        }
        result
    }

    fn end_telemetry(&mut self, status: u16, outcome: &str) {
        if let Some(span) = self.telemetry_span.take() {
            span.end(
                vec![
                    ("protocol", self.protocol.name().into()),
                    ("alias", self.alias.clone()),
                    ("upstream", self.upstream.clone()),
                    ("model", self.model.clone()),
                    ("revision", self.route_revision.clone()),
                    ("status", status.to_string()),
                    ("outcome", outcome.to_owned()),
                ],
                Some(status),
                outcome == "cancelled",
            );
        }
    }

    fn record_completion(
        &mut self,
        status: u16,
        outcome: &str,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), ()>>> {
        if self.finished {
            return None;
        }
        if matches!(
            outcome,
            "stream_error"
                | "bedrock_stream_error"
                | "bedrock_stream_exception"
                | "upstream_stream_failed"
                | "upstream_bedrock_stream_failed"
                | "expected_event_stream"
                | "expected_bedrock_event_stream"
                | "upstream_timeout"
        ) && (status >= 500 || (outcome == "bedrock_stream_exception" && status == 424))
            && let Some(guard) = &mut self.scheduler_guard
        {
            guard.failure();
        }
        self.finished = true;
        self.end_attempt(status, outcome);
        let verified_failure =
            status != 200 && outcome != "cancelled" && self.validated_terminal_usage;
        if (status == 200 || verified_failure) && self.financial_usage_unknown.is_none() {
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
            let metered = if self.financial_usage_unknown.is_some() {
                UsageTokens::default()
            } else {
                UsageTokens {
                    prompt: self.prompt,
                    completion: self.completion,
                    cached: self.cached,
                    cache_write: self.cache_write,
                }
            };
            let mut charge = if status == 200 {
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
            if let Some(reason) = self.financial_usage_unknown
                && let Some(quote) = &mut charge
            {
                quote.reason = Some(reason.into());
            }
            let last = self.attempt_rows.len();
            for (index, attempt) in self.attempt_rows.iter_mut().enumerate() {
                if attempt.dispatched {
                    let tokens = if index + 1 == last && (status == 200 || verified_failure) {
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
            cache_write_input_tokens=self.cache_write, total_tokens,
            financial_usage_unknown_reason=?self.financial_usage_unknown);
        completion
    }
}

impl Drop for Audit {
    fn drop(&mut self) {
        self.finish(499, "cancelled");
        self.end_telemetry(499, "cancelled");
    }
}

#[cfg(test)]
mod trace_tests {
    use super::*;

    #[test]
    fn websocket_terminal_usage_requires_complete_consistent_bounded_counts() {
        let valid = serde_json::json!({"input_tokens":5,"output_tokens":2,"input_tokens_details":{"cached_tokens":2},"cache_write_input_tokens":1});
        let parsed = validated_websocket_usage(&valid).unwrap();
        assert_eq!(
            (
                parsed.input,
                parsed.output,
                parsed.total,
                parsed.cached,
                parsed.cache_write
            ),
            (5, 2, 7, Some(2), Some(1))
        );
        for bad in [
            serde_json::json!({"input_tokens":0,"output_tokens":0,"total_tokens":5}),
            serde_json::json!({"input_tokens":i64::MAX,"output_tokens":1}),
            serde_json::json!({"input_tokens":5,"output_tokens":0,"input_tokens_details":{"cached_tokens":6}}),
            serde_json::json!({"input_tokens":5,"output_tokens":0,"input_token_details":{"cached_tokens":3},"cache_write_input_tokens":3}),
            serde_json::json!({"input_tokens":5,"output_tokens":0,"input_tokens_details":{"cached_tokens":null}}),
            serde_json::json!({"input_tokens":5,"output_tokens":0,"input_token_details":{"cached_tokens":1},"input_tokens_details":{"cached_tokens":2}}),
            serde_json::json!({"input_tokens":5,"total_tokens":5}),
        ] {
            assert!(validated_websocket_usage(&bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn explicitly_unknown_usage_clears_stale_partial_counts() {
        let mut audit = Audit::new();
        audit.usage(&serde_json::json!({"prompt_tokens":9,"completion_tokens":2,"cached_input_tokens":1,"cache_write_input_tokens":3}));
        audit.usage(&serde_json::json!({"prompt_tokens":null,"cached_input_tokens":null,"cache_write_input_tokens":null}));
        assert_eq!(audit.prompt, None);
        assert_eq!(audit.cached, None);
        assert_eq!(audit.cache_write, None);
        assert_eq!(audit.completion, Some(2));
    }

    #[test]
    fn terminal_usage_requires_dispatched_attempt_and_complete_consistent_counts() {
        let mut audit = Audit::new();
        let complete =
            serde_json::json!({"prompt_tokens":3,"completion_tokens":2,"total_tokens":5});
        audit.validated_terminal_usage(&complete);
        assert!(!audit.validated_terminal_usage);
        audit.dispatch_attempt();
        audit.validated_terminal_usage(
            &serde_json::json!({"prompt_tokens":3,"completion_tokens":2,"total_tokens":8}),
        );
        assert!(!audit.validated_terminal_usage);
        audit.validated_terminal_usage(&complete);
        assert!(audit.validated_terminal_usage);
        audit.begin_attempt();
        assert!(!audit.validated_terminal_usage);
        audit.validated_terminal_usage(&complete);
        assert!(!audit.validated_terminal_usage);
    }

    #[tokio::test]
    async fn durable_upstream_failure_after_content_applies_penalty() {
        let mut scheduler = crate::scheduler::Scheduler::default();
        let protocol = crate::capabilities::Protocol::ChatCompletions;
        let guard = scheduler
            .reserve("upstream", "account", 1, "model", protocol, true)
            .unwrap();
        let mut audit = Audit::new();
        audit.scheduler_guard = Some(guard);
        audit.dispatch_attempt();
        audit.first_content();
        let observed = scheduler.latency("upstream", "account", 1, "model", protocol);
        audit.finish_durable(502, "stream_error").await.unwrap();
        assert_eq!(
            scheduler.latency("upstream", "account", 1, "model", protocol),
            observed
        );
        assert_eq!(scheduler.status()["valid_samples"], 1);
        assert_eq!(scheduler.status()["penalized_samples"], 1);

        let guard = scheduler
            .reserve("upstream", "account", 2, "model", protocol, true)
            .unwrap();
        let mut local_failure = Audit::new();
        local_failure.scheduler_guard = Some(guard);
        local_failure.dispatch_attempt();
        local_failure.first_content();
        let observed = scheduler.latency("upstream", "account", 2, "model", protocol);
        local_failure
            .finish_durable(503, "usage_commit_failed")
            .await
            .unwrap();
        assert_eq!(
            scheduler.latency("upstream", "account", 2, "model", protocol),
            observed
        );

        let guard = scheduler
            .reserve("upstream", "account", 3, "model", protocol, true)
            .unwrap();
        let mut local_store_failure = Audit::new();
        local_store_failure.scheduler_guard = Some(guard);
        local_store_failure.dispatch_attempt();
        local_store_failure.first_content();
        let observed = scheduler.latency("upstream", "account", 3, "model", protocol);
        local_store_failure.suppress_upstream_penalty();
        local_store_failure.finish(502, "upstream_stream_failed");
        assert_eq!(
            scheduler.latency("upstream", "account", 3, "model", protocol),
            observed
        );
    }

    #[test]
    fn tracestate_validates_members_and_preserves_parent() {
        let mut h = axum::http::HeaderMap::new();
        h.insert(
            "traceparent",
            "00-12345678901234567890123456789012-1234567890123456-01"
                .parse()
                .unwrap(),
        );
        h.append(
            "tracestate",
            " ,vendor=abc,1tenant@system=opaque value,,"
                .parse()
                .unwrap(),
        );
        h.append("tracestate", " other=two ".parse().unwrap());
        let trace = Trace::from_headers(&h);
        assert_eq!(
            trace.state.as_deref(),
            Some("vendor=abc,1tenant@system=opaque value,other=two")
        );
        for invalid in [
            "A=x",
            "1simple=x",
            "a@1system=x",
            "a@b@c=x",
            "a=",
            "a=x=y",
            "a=hi\tthere",
            "a=1,a=2",
        ] {
            h.remove("tracestate");
            h.insert("tracestate", invalid.parse().unwrap());
            let trace = Trace::from_headers(&h);
            assert!(trace.state.is_none(), "{invalid}");
            assert!(trace.parent.is_some(), "{invalid}");
        }
        h.insert(
            "tracestate",
            format!(
                "a={},b={},c={}",
                "x".repeat(256),
                "y".repeat(256),
                "z".repeat(3)
            )
            .parse()
            .unwrap(),
        );
        assert!(Trace::from_headers(&h).state.unwrap().len() > 512);
        h.insert(
            "tracestate",
            (0..33)
                .map(|n| format!("a{n}=v"))
                .collect::<Vec<_>>()
                .join(",")
                .parse()
                .unwrap(),
        );
        assert!(Trace::from_headers(&h).state.is_none());
        h.insert("traceparent", "invalid".parse().unwrap());
        h.insert("tracestate", "a=b".parse().unwrap());
        let trace = Trace::from_headers(&h);
        assert!(trace.parent.is_none());
        assert!(trace.state.is_none());
    }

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
