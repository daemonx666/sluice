use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, mpsc},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

const CAPACITY: usize = 1024;
const BATCH: usize = 64;
const RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
const EXPORT_BUDGET: Duration = Duration::from_secs(5);
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(6);

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub otlp: Option<OtlpConfig>,
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct OtlpConfig {
    pub endpoint: String,
    #[serde(default = "default_service")]
    pub service_name: String,
    #[serde(default = "default_ratio")]
    pub root_sample_ratio: f64,
    pub credential_env: Option<String>,
    pub egress: crate::egress::Config,
}
fn default_service() -> String {
    "sluice".into()
}
fn default_ratio() -> f64 {
    1.0
}

impl Config {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        let Some(c) = &self.otlp else {
            return Ok(());
        };
        let url = reqwest::Url::parse(&c.endpoint).map_err(|_| "invalid OTLP endpoint")?;
        if url.query().is_some() || url.fragment().is_some() {
            return Err("OTLP endpoint must not contain a query or fragment".into());
        }
        c.egress.check_url(&url)?;
        if c.egress.proxy_env.is_some() && !c.egress.allow_private {
            return Err(
                "OTLP proxy requires allow_private and a trusted proxy address policy".into(),
            );
        }
        if c.service_name.is_empty()
            || c.service_name.len() > 128
            || c.service_name.chars().any(char::is_control)
        {
            return Err("invalid OTLP service name".into());
        }
        if !c.root_sample_ratio.is_finite() || !(0.0..=1.0).contains(&c.root_sample_ratio) {
            return Err("invalid OTLP root sample ratio".into());
        }
        if c.credential_env.as_ref().is_some_and(|name| {
            name.is_empty()
                || name.len() > 256
                || name.contains('=')
                || name.chars().any(char::is_control)
                || !has_secret(name)
        }) {
            return Err("missing or invalid OTLP credential environment variable".into());
        }
        if c.egress
            .proxy_env
            .as_ref()
            .is_some_and(|name| !has_secret(name))
        {
            return Err("missing OTLP egress proxy".into());
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct Exporter {
    tx: mpsc::Sender<Value>,
    cancel: CancellationToken,
    worker: Arc<Mutex<Option<JoinHandle<()>>>>,
    outstanding: Arc<AtomicUsize>,
    queued: Arc<AtomicUsize>,
    pub ratio: f64,
}

struct WorkerCounts {
    outstanding: Arc<AtomicUsize>,
    queued: Arc<AtomicUsize>,
}

impl Exporter {
    pub fn start(c: &OtlpConfig) -> Result<Self, String> {
        let policy = crate::egress::Policy::load(&c.egress)?;
        let endpoint = reqwest::Url::parse(&c.endpoint).map_err(|_| "invalid OTLP endpoint")?;
        policy.check_url(&endpoint)?;
        let client = policy
            .http(
                reqwest::Client::builder()
                    .retry(reqwest::retry::never())
                    .timeout(Duration::from_secs(3)),
            )?
            .build()
            .map_err(|_| "invalid OTLP HTTP client")?;
        let auth = c
            .credential_env
            .as_ref()
            .map(|name| {
                let secret = std::env::var(name).map_err(|_| "missing OTLP credential")?;
                if secret.is_empty() {
                    return Err("invalid OTLP credential");
                }
                let mut value = reqwest::header::HeaderValue::from_str(&secret)
                    .map_err(|_| "invalid OTLP credential")?;
                value.set_sensitive(true);
                Ok(value)
            })
            .transpose()?;
        let (tx, rx) = mpsc::channel(CAPACITY);
        let cancel = CancellationToken::new();
        let outstanding = Arc::new(AtomicUsize::new(0));
        let queued = Arc::new(AtomicUsize::new(0));
        let worker = tokio::spawn(run(
            rx,
            cancel.clone(),
            client,
            endpoint,
            auth,
            c.service_name.clone(),
            WorkerCounts {
                outstanding: outstanding.clone(),
                queued: queued.clone(),
            },
        ));
        Ok(Self {
            tx,
            cancel,
            worker: Arc::new(Mutex::new(Some(worker))),
            outstanding,
            queued,
            ratio: c.root_sample_ratio,
        })
    }

    pub fn send(&self, span: Value) {
        match self.tx.try_reserve() {
            Ok(permit) => {
                self.outstanding.fetch_add(1, Ordering::Relaxed);
                self.queued.fetch_add(1, Ordering::Relaxed);
                crate::metrics::telemetry_enqueue();
                permit.send(span);
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                crate::metrics::telemetry_event("drop_full", 1)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                crate::metrics::telemetry_event("drop_closed", 1)
            }
        }
    }

    pub async fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(mut worker) = self.worker.lock().await.take() {
            match tokio::time::timeout(SHUTDOWN_BUDGET, &mut worker).await {
                Ok(Ok(())) => crate::metrics::telemetry_event("shutdown", 1),
                Ok(Err(_)) => crate::metrics::telemetry_shutdown_failure(
                    "drop_worker",
                    "worker_failed",
                    self.outstanding.swap(0, Ordering::Relaxed) as u64,
                    self.queued.swap(0, Ordering::Relaxed) as u64,
                ),
                Err(_) => {
                    worker.abort();
                    let _ = worker.await;
                    crate::metrics::telemetry_shutdown_failure(
                        "drop_shutdown",
                        "shutdown_timeout",
                        self.outstanding.swap(0, Ordering::Relaxed) as u64,
                        self.queued.swap(0, Ordering::Relaxed) as u64,
                    );
                }
            }
        }
    }
}

pub(crate) struct Span {
    exporter: Exporter,
    trace: crate::audit::Trace,
    name: &'static str,
    kind: u8,
    start: u128,
    clock: Instant,
}
impl Span {
    pub fn start(
        exporter: Exporter,
        trace: crate::audit::Trace,
        name: &'static str,
        kind: u8,
    ) -> Option<Self> {
        if u8::from_str_radix(&trace.flags, 16).unwrap_or(0) & 1 == 0 {
            return None;
        }
        Some(Self {
            exporter,
            trace,
            name,
            kind,
            start: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
            clock: Instant::now(),
        })
    }
    pub fn end(
        self,
        attributes: Vec<(&'static str, String)>,
        status: Option<u16>,
        cancelled: bool,
    ) {
        let mut attrs: Vec<_> = attributes
            .into_iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|(key, value)| {
                let bounded: String = value
                    .chars()
                    .take(128)
                    .filter(|c| !c.is_control())
                    .collect();
                json!({"key":key,"value":{"stringValue":bounded}})
            })
            .collect();
        let error = !cancelled
            && status.is_some_and(|status| match self.kind {
                3 => (400..=599).contains(&status),
                1 | 2 => (500..=599).contains(&status),
                _ => false,
            });
        if error {
            let error_type = match self.kind {
                3 => "upstream_error",
                2 => "server_error",
                _ => "gateway_error",
            };
            attrs.push(json!({"key":"error.type","value":{"stringValue":error_type}}));
        }
        let mut span = json!({"traceId":self.trace.id,"spanId":self.trace.span,"name":self.name,"kind":self.kind,
            "flags":u8::from_str_radix(&self.trace.flags,16).unwrap_or(0),
            "startTimeUnixNano":self.start.to_string(),"endTimeUnixNano":(self.start+self.clock.elapsed().as_nanos()).to_string(),"attributes":attrs});
        if let Some(parent) = self.trace.parent {
            span["parentSpanId"] = json!(parent);
        }
        if let Some(state) = self.trace.state {
            span["traceState"] = json!(state);
        }
        if error {
            span["status"] = json!({"code": 2});
        }
        self.exporter.send(span);
    }
}

async fn run(
    mut rx: mpsc::Receiver<Value>,
    cancel: CancellationToken,
    client: reqwest::Client,
    endpoint: reqwest::Url,
    auth: Option<reqwest::header::HeaderValue>,
    service: String,
    counts: WorkerCounts,
) {
    let WorkerCounts {
        outstanding,
        queued,
    } = counts;
    let mut interval = tokio::time::interval(Duration::from_millis(500));
    let mut batch = Vec::with_capacity(BATCH);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => { rx.close(); while let Some(span) = rx.recv().await { queued.fetch_sub(1, Ordering::Relaxed); crate::metrics::telemetry_dequeue(); batch.push(span); if batch.len() == BATCH { flush(&client, &endpoint, &auth, &service, &mut batch, &outstanding).await; } } if !batch.is_empty() { flush(&client, &endpoint, &auth, &service, &mut batch, &outstanding).await; } break; }
            item = rx.recv() => match item { Some(span) => { queued.fetch_sub(1, Ordering::Relaxed); crate::metrics::telemetry_dequeue(); batch.push(span); if batch.len() == BATCH { flush(&client, &endpoint, &auth, &service, &mut batch, &outstanding).await; } }, None => break },
            _ = interval.tick(), if !batch.is_empty() => flush(&client, &endpoint, &auth, &service, &mut batch, &outstanding).await,
        }
    }
}

async fn flush(
    client: &reqwest::Client,
    endpoint: &reqwest::Url,
    auth: &Option<reqwest::header::HeaderValue>,
    service: &str,
    batch: &mut Vec<Value>,
    outstanding: &AtomicUsize,
) {
    let count = batch.len();
    export(client, endpoint, auth, service, batch).await;
    outstanding.fetch_sub(count, Ordering::Relaxed);
}

async fn export(
    client: &reqwest::Client,
    endpoint: &reqwest::Url,
    auth: &Option<reqwest::header::HeaderValue>,
    service: &str,
    batch: &mut Vec<Value>,
) {
    let count = batch.len() as u64;
    let spans = std::mem::take(batch);
    let body = json!({"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":service}}]},"scopeSpans":[{"scope":{"name":"sluice"},"spans":spans}]}]});
    let deadline = tokio::time::Instant::now() + EXPORT_BUDGET;
    for attempt in 0..3u64 {
        let mut request = client.post(endpoint.clone()).json(&body);
        if let Some(auth) = auth {
            request = request.header(reqwest::header::AUTHORIZATION, auth.clone());
        }
        let result = tokio::time::timeout_at(deadline, request.send()).await;
        let retry_after = match result {
            Ok(Ok(response)) if response.status() == reqwest::StatusCode::OK => {
                let mut bytes = Vec::new();
                let mut stream = response.bytes_stream();
                loop {
                    match tokio::time::timeout_at(deadline, stream.next()).await {
                        Ok(Some(Ok(chunk))) => {
                            if bytes.len().saturating_add(chunk.len()) > RESPONSE_LIMIT {
                                crate::metrics::telemetry_event("failed", count);
                                return;
                            }
                            bytes.extend_from_slice(&chunk);
                        }
                        Ok(None) => break,
                        _ => {
                            crate::metrics::telemetry_event("failed", count);
                            return;
                        }
                    }
                }
                let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
                    crate::metrics::telemetry_event("failed", count);
                    return;
                };
                if !value.is_object() {
                    crate::metrics::telemetry_event("failed", count);
                    return;
                }
                let rejected = if let Some(partial) =
                    value.get("partialSuccess").filter(|value| !value.is_null())
                {
                    let Some(partial) = partial.as_object() else {
                        crate::metrics::telemetry_event("failed", count);
                        return;
                    };
                    if partial
                        .get("errorMessage")
                        .is_some_and(|value| !value.is_null() && !value.is_string())
                    {
                        crate::metrics::telemetry_event("failed", count);
                        return;
                    }
                    let rejected = match partial.get("rejectedSpans") {
                        None | Some(Value::Null) => Some(0),
                        Some(v) => v
                            .as_str()
                            .and_then(|s| s.parse::<u64>().ok())
                            .or_else(|| v.as_u64()),
                    };
                    let Some(rejected) = rejected.filter(|n| *n <= count) else {
                        crate::metrics::telemetry_event("failed", count);
                        return;
                    };
                    crate::metrics::telemetry_event("partial", rejected);
                    rejected
                } else {
                    0
                };
                crate::metrics::telemetry_event("sent", count.saturating_sub(rejected));
                return;
            }
            Ok(Ok(response)) if matches!(response.status().as_u16(), 429 | 502 | 503 | 504) => {
                response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| {
                        if !s.is_empty() && s.bytes().all(|byte| byte.is_ascii_digit()) {
                            Some(
                                s.parse::<u64>()
                                    .map(Duration::from_secs)
                                    .unwrap_or(EXPORT_BUDGET),
                            )
                        } else {
                            httpdate::parse_http_date(s)
                                .ok()
                                .map(|t| t.duration_since(SystemTime::now()).unwrap_or_default())
                        }
                    })
            }
            Ok(Err(_)) => None,
            _ => {
                crate::metrics::telemetry_event("failed", count);
                return;
            }
        };
        if attempt == 2 {
            break;
        }
        let jitter = (uuid::Uuid::new_v4().as_bytes()[0] as u64) % 100;
        let wait = retry_after.unwrap_or(Duration::from_millis(200 * (1 << attempt) + jitter));
        if wait >= deadline.saturating_duration_since(tokio::time::Instant::now()) {
            break;
        }
        crate::metrics::telemetry_event("retries", 1);
        tokio::time::sleep(wait).await;
    }
    crate::metrics::telemetry_event("failed", count);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> Config {
        Config {
            otlp: Some(OtlpConfig {
                endpoint: "https://collector.example/otlp/v1/traces".into(),
                service_name: "sluice".into(),
                root_sample_ratio: 1.0,
                credential_env: None,
                egress: crate::egress::Config {
                    allowed_hosts: vec!["collector.example".into()],
                    ..Default::default()
                },
            }),
        }
    }

    #[test]
    fn validates_endpoint_sampling_and_egress() {
        let mut config = settings();
        assert!(config.validate(&|_| true).is_ok());
        for endpoint in [
            "https://user@collector.example/v1/traces",
            "https://collector.example/v1/traces?q=secret",
            "https://collector.example/v1/traces#fragment",
            "http://collector.example/v1/traces",
            "https://other.example/v1/traces",
        ] {
            config.otlp.as_mut().unwrap().endpoint = endpoint.into();
            assert!(config.validate(&|_| true).is_err(), "{endpoint}");
        }
        config.otlp.as_mut().unwrap().endpoint =
            "https://collector.example/collector/traces".into();
        assert!(config.validate(&|_| true).is_ok());
        config = settings();
        for ratio in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
            config.otlp.as_mut().unwrap().root_sample_ratio = ratio;
            assert!(config.validate(&|_| true).is_err());
        }
        config = settings();
        config.otlp.as_mut().unwrap().credential_env = Some("OTLP_SECRET".into());
        assert!(config.validate(&|_| false).is_err());
        config = settings();
        config.otlp.as_mut().unwrap().egress.proxy_env = Some("OTLP_PROXY".into());
        assert!(config.validate(&|_| true).is_err());
        config.otlp.as_mut().unwrap().egress.allow_private = true;
        assert!(config.validate(&|_| false).is_err());
        assert!(config.validate(&|_| true).is_ok());
    }
}
