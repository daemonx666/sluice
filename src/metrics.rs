use crate::capabilities::Protocol;
use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{Mutex, OnceLock},
};

const BOUNDS_MS: [u64; 13] = [
    10, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 30_000, 90_000, 180_000, 600_000,
];
const BOUND_LABELS: [&str; 13] = [
    "0.01", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "90", "180", "600",
];

#[derive(Clone, Default)]
struct Histogram {
    buckets: [u64; BOUNDS_MS.len()],
    count: u64,
    sum_ms: u128,
}

impl Histogram {
    fn observe(&mut self, millis: u64) {
        self.count = self.count.saturating_add(1);
        self.sum_ms = self.sum_ms.saturating_add(u128::from(millis));
        for (count, bound) in self.buckets.iter_mut().zip(BOUNDS_MS) {
            if millis <= bound {
                *count = count.saturating_add(1);
            }
        }
    }

    fn render(&self, out: &mut String, name: &str, protocol: &str) {
        for (bound, count) in BOUND_LABELS.iter().zip(self.buckets) {
            let _ = writeln!(
                out,
                "{name}_bucket{{protocol=\"{protocol}\",le=\"{bound}\"}} {count}"
            );
        }
        let _ = writeln!(
            out,
            "{name}_bucket{{protocol=\"{protocol}\",le=\"+Inf\"}} {}",
            self.count
        );
        let _ = writeln!(
            out,
            "{name}_sum{{protocol=\"{protocol}\"}} {}.{:03}",
            self.sum_ms / 1000,
            self.sum_ms % 1000
        );
        let _ = writeln!(
            out,
            "{name}_count{{protocol=\"{protocol}\"}} {}",
            self.count
        );
    }
}

#[derive(Clone, Default)]
struct ProtocolMetrics {
    requests: BTreeMap<u16, u64>,
    dispatches: u64,
    duration: Histogram,
    first_byte: Histogram,
}

#[derive(Clone, Default)]
struct Metrics {
    scheduler_choices: BTreeMap<&'static str, u64>,
    scheduler_fallbacks: BTreeMap<&'static str, u64>,
    scheduler_active: u64,
    first_content: Histogram,
    telemetry_queued: u64,
    telemetry_events: BTreeMap<&'static str, u64>,
    response_cache: BTreeMap<&'static str, u64>,
    traffic_hits: BTreeMap<(&'static str, &'static str, bool), u64>,
    websocket_event_rejections: BTreeMap<(&'static str, &'static str), u64>,
    websocket_lifecycle: BTreeMap<&'static str, u64>,
    business_mcp_calls: BTreeMap<&'static str, u64>,
    inflight: u64,
    protocols: BTreeMap<&'static str, ProtocolMetrics>,
}

impl Metrics {
    fn start(&mut self) {
        self.inflight = self.inflight.saturating_add(1);
    }

    fn finish(
        &mut self,
        protocol: Protocol,
        status: u16,
        elapsed_ms: u64,
        first_ms: Option<u64>,
        dispatched: usize,
    ) {
        self.inflight = self.inflight.saturating_sub(1);
        let data = self.protocols.entry(protocol.name()).or_default();
        let status = if (100..=599).contains(&status) {
            status
        } else {
            0
        };
        let count = data.requests.entry(status).or_default();
        *count = count.saturating_add(1);
        data.dispatches = data
            .dispatches
            .saturating_add(u64::try_from(dispatched).unwrap_or(u64::MAX));
        data.duration.observe(elapsed_ms);
        if let Some(first) = first_ms {
            data.first_byte.observe(first);
        }
    }

    fn render(&self) -> String {
        let mut out = String::new();
        out.push_str("# HELP sluice_scheduler_active Local upstream account requests in flight.\n# TYPE sluice_scheduler_active gauge\n");
        let _ = writeln!(out, "sluice_scheduler_active {}", self.scheduler_active);
        out.push_str("# HELP sluice_scheduler_choices_total Local routing strategy selections.\n# TYPE sluice_scheduler_choices_total counter\n");
        for (strategy, count) in &self.scheduler_choices {
            let _ = writeln!(
                out,
                "sluice_scheduler_choices_total{{strategy=\"{strategy}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_scheduler_fallbacks_total Local routing fallback decisions.\n# TYPE sluice_scheduler_fallbacks_total counter\n");
        for (reason, count) in &self.scheduler_fallbacks {
            let _ = writeln!(
                out,
                "sluice_scheduler_fallbacks_total{{reason=\"{reason}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_first_content_seconds Time from upstream dispatch to first content.\n# TYPE sluice_first_content_seconds histogram\n");
        self.first_content
            .render(&mut out, "sluice_first_content_seconds", "all");
        out.push_str("# HELP sluice_telemetry_queued Spans waiting for export.\n# TYPE sluice_telemetry_queued gauge\n");
        let _ = writeln!(out, "sluice_telemetry_queued {}", self.telemetry_queued);
        out.push_str("# HELP sluice_telemetry_events_total OTLP exporter events and span counts.\n# TYPE sluice_telemetry_events_total counter\n");
        for (event, count) in &self.telemetry_events {
            let _ = writeln!(
                out,
                "sluice_telemetry_events_total{{event=\"{event}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_response_cache_events_total Exact response cache lookup and eviction events.\n# TYPE sluice_response_cache_events_total counter\n");
        for (event, count) in &self.response_cache {
            let _ = writeln!(
                out,
                "sluice_response_cache_events_total{{event=\"{event}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_traffic_policy_hits_total Traffic policy limit decisions.\n# TYPE sluice_traffic_policy_hits_total counter\n");
        for ((scope, kind, shadow), count) in &self.traffic_hits {
            let _ = writeln!(
                out,
                "sluice_traffic_policy_hits_total{{scope=\"{scope}\",kind=\"{kind}\",shadow=\"{shadow}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_websocket_event_rejections_total WebSocket event admission rejections.\n# TYPE sluice_websocket_event_rejections_total counter\n");
        for ((scope, kind), count) in &self.websocket_event_rejections {
            let _ = writeln!(
                out,
                "sluice_websocket_event_rejections_total{{scope=\"{scope}\",kind=\"{kind}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_business_mcp_calls_total Business MCP tool calls by terminal status.\n# TYPE sluice_business_mcp_calls_total counter\n");
        for (status, count) in &self.business_mcp_calls {
            let _ = writeln!(
                out,
                "sluice_business_mcp_calls_total{{status=\"{status}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_websocket_lifecycle_total WebSocket audio and steering lifecycle events.\n# TYPE sluice_websocket_lifecycle_total counter\n");
        for (event, count) in &self.websocket_lifecycle {
            let _ = writeln!(
                out,
                "sluice_websocket_lifecycle_total{{event=\"{event}\"}} {count}"
            );
        }
        out.push_str("# HELP sluice_requests_in_flight Requests currently being handled.\n# TYPE sluice_requests_in_flight gauge\n");
        let _ = writeln!(out, "sluice_requests_in_flight {}", self.inflight);
        out.push_str("# HELP sluice_requests_total Completed requests by protocol and HTTP status.\n# TYPE sluice_requests_total counter\n");
        for (protocol, data) in &self.protocols {
            for (status, count) in &data.requests {
                let _ = writeln!(
                    out,
                    "sluice_requests_total{{protocol=\"{protocol}\",status=\"{status}\"}} {count}"
                );
            }
        }
        out.push_str("# HELP sluice_upstream_dispatches_total Requests actually dispatched upstream.\n# TYPE sluice_upstream_dispatches_total counter\n");
        for (protocol, data) in &self.protocols {
            let _ = writeln!(
                out,
                "sluice_upstream_dispatches_total{{protocol=\"{protocol}\"}} {}",
                data.dispatches
            );
        }
        out.push_str("# HELP sluice_request_duration_seconds Request duration in seconds.\n# TYPE sluice_request_duration_seconds histogram\n");
        for (protocol, data) in &self.protocols {
            data.duration
                .render(&mut out, "sluice_request_duration_seconds", protocol);
        }
        out.push_str("# HELP sluice_first_byte_seconds Time until the first response segment is ready, including cache hits.\n# TYPE sluice_first_byte_seconds histogram\n");
        for (protocol, data) in &self.protocols {
            data.first_byte
                .render(&mut out, "sluice_first_byte_seconds", protocol);
        }
        out
    }
}

fn metrics() -> &'static Mutex<Metrics> {
    static METRICS: OnceLock<Mutex<Metrics>> = OnceLock::new();
    METRICS.get_or_init(|| Mutex::new(Metrics::default()))
}

pub(crate) fn scheduler_choice(strategy: &'static str) {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = state.scheduler_choices.entry(strategy).or_default();
    *count = count.saturating_add(1);
}
pub(crate) fn scheduler_fallback(reason: &'static str) {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = state.scheduler_fallbacks.entry(reason).or_default();
    *count = count.saturating_add(1);
}
pub(crate) fn scheduler_active(start: bool) {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    state.scheduler_active = if start {
        state.scheduler_active.saturating_add(1)
    } else {
        state.scheduler_active.saturating_sub(1)
    };
}
pub(crate) fn first_content(millis: u64) {
    metrics()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .first_content
        .observe(millis);
}

pub(crate) fn telemetry_event(event: &'static str, amount: u64) {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = state.telemetry_events.entry(event).or_default();
    *count = count.saturating_add(amount);
}

pub(crate) fn telemetry_enqueue() {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    state.telemetry_queued = state.telemetry_queued.saturating_add(1);
    let count = state.telemetry_events.entry("accepted").or_default();
    *count = count.saturating_add(1);
}

pub(crate) fn telemetry_dequeue() {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    state.telemetry_queued = state.telemetry_queued.saturating_sub(1);
}

pub(crate) fn telemetry_shutdown_failure(
    drop_event: &'static str,
    failure_event: &'static str,
    dropped: u64,
    queued: u64,
) {
    let mut state = metrics().lock().unwrap_or_else(|e| e.into_inner());
    state.telemetry_queued = state.telemetry_queued.saturating_sub(queued);
    let count = state.telemetry_events.entry(drop_event).or_default();
    *count = count.saturating_add(dropped);
    let count = state.telemetry_events.entry(failure_event).or_default();
    *count = count.saturating_add(1);
}

pub fn response_cache_event(event: &'static str) {
    let mut metrics = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = metrics.response_cache.entry(event).or_default();
    *count = count.saturating_add(1);
}

pub fn websocket_event_rejected(scope: &'static str, kind: &'static str) {
    let mut metrics = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = metrics
        .websocket_event_rejections
        .entry((scope, kind))
        .or_default();
    *count = count.saturating_add(1);
}

pub fn business_mcp_call(status: &'static str) {
    let mut metrics = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = metrics.business_mcp_calls.entry(status).or_default();
    *count = count.saturating_add(1);
}

pub fn websocket_lifecycle(event: &'static str) {
    let mut metrics = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = metrics.websocket_lifecycle.entry(event).or_default();
    *count = count.saturating_add(1);
}

pub fn websocket_lifecycle_status() -> BTreeMap<&'static str, u64> {
    metrics()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .websocket_lifecycle
        .clone()
}

pub fn traffic_hit(scope: &'static str, kind: &'static str, shadow: bool) {
    let mut metrics = metrics().lock().unwrap_or_else(|e| e.into_inner());
    let count = metrics
        .traffic_hits
        .entry((scope, kind, shadow))
        .or_default();
    *count = count.saturating_add(1);
}

pub fn start() {
    metrics().lock().unwrap_or_else(|e| e.into_inner()).start();
}

pub fn finish(
    protocol: Protocol,
    status: u16,
    elapsed_ms: u64,
    first_ms: Option<u64>,
    dispatched: usize,
) {
    metrics()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .finish(protocol, status, elapsed_ms, first_ms, dispatched);
}

pub fn render(
    accounts: &[crate::routing::AccountStatus],
    cluster: Option<Result<crate::cluster::Snapshot, ()>>,
) -> String {
    let snapshot = metrics().lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut out = snapshot.render();
    let mut rejected = 0;
    let mut exhausted = 0;
    let mut unhealthy = 0;
    let mut qualification_blocked = 0;
    for account in accounts {
        match account.state {
            "rejected" => rejected += 1,
            "exhausted" => exhausted += 1,
            "disabled" => {}
            "qualification_blocked" => qualification_blocked += 1,
            _ if matches!(
                account.probe,
                Some("temporary" | "rate_limited" | "quota_unavailable")
            ) =>
            {
                unhealthy += 1;
            }
            _ => {}
        }
    }
    out.push_str("# HELP sluice_upstream_accounts_problem Upstream accounts with a problem by reason.\n# TYPE sluice_upstream_accounts_problem gauge\n");
    for (reason, count) in [
        ("credential_rejected", rejected),
        ("quota_exhausted", exhausted),
        ("probe_unhealthy", unhealthy),
        ("qualification_blocked", qualification_blocked),
    ] {
        let _ = writeln!(
            out,
            "sluice_upstream_accounts_problem{{reason=\"{reason}\"}} {count}"
        );
    }
    if let Some(cluster) = cluster {
        out.push_str("# HELP sluice_cluster_state_available Whether cluster membership can be read.\n# TYPE sluice_cluster_state_available gauge\n");
        let _ = writeln!(
            out,
            "sluice_cluster_state_available {}",
            u8::from(cluster.is_ok())
        );
        if let Ok(cluster) = cluster {
            out.push_str("# HELP sluice_cluster_active_nodes Cluster members with a current heartbeat.\n# TYPE sluice_cluster_active_nodes gauge\n");
            let _ = writeln!(out, "sluice_cluster_active_nodes {}", cluster.nodes.len());
            out.push_str("# HELP sluice_cluster_config_drift Whether active cluster members report different config revisions.\n# TYPE sluice_cluster_config_drift gauge\n");
            let _ = writeln!(
                out,
                "sluice_cluster_config_drift {}",
                u8::from(cluster.config_drift)
            );
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_fixed_buckets_and_missing_first_byte() {
        let mut data = Metrics::default();
        data.start();
        data.start();
        data.finish(Protocol::Responses, 200, 51, Some(10), 2);
        data.finish(Protocol::Responses, 499, 3, None, 0);
        let text = data.render();
        assert!(text.contains("sluice_requests_in_flight 0\n"));
        assert!(text.contains("sluice_requests_total{protocol=\"responses\",status=\"200\"} 1\n"));
        assert!(text.contains("sluice_upstream_dispatches_total{protocol=\"responses\"} 2\n"));
        assert!(text.contains(
            "sluice_request_duration_seconds_bucket{protocol=\"responses\",le=\"0.05\"} 1\n"
        ));
        assert!(
            text.contains("sluice_request_duration_seconds_sum{protocol=\"responses\"} 0.054\n")
        );
        assert!(text.contains("sluice_first_byte_seconds_count{protocol=\"responses\"} 1\n"));
    }
}
