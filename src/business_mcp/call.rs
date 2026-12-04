//! `tools/call`: authorization, admission, dispatch and result handling.
use super::{
    KeySlot, Runtime, SlotError, ToolState,
    http::{Caller, error_body, json_response, rpc_error},
    schema,
    session::{BeginError, Inflight, Session},
    upstream::{self, Context, Failure, Progress, Rpc},
};
use crate::{
    distributed_traffic::{SharedError, SharedRequest},
    gateway::Gateway,
    mcp_http::valid_id,
    traffic::{Admission, Limited},
};
use axum::{
    body::Body,
    http::{HeaderValue, StatusCode, header},
    response::Response,
};
use bytes::Bytes;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, mpsc},
    time::{Instant, timeout},
};

const ADMISSION_TIMEOUT: Duration = Duration::from_secs(3);
const AUTH_TIMEOUT: Duration = Duration::from_secs(2);
const RECORD_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Request<'a> {
    pub g: &'a Arc<Gateway>,
    pub runtime: &'a Arc<Runtime>,
    pub caller: &'a Caller,
    pub session: Arc<Session>,
    pub rpc_id: Value,
    pub request_id: String,
}

/// Identifies a JSON-RPC id (string or integer) as a map key.
pub(super) fn request_key(id: &Value) -> String {
    id.to_string()
}

/// One audit record per call, written exactly once. It records the tool,
/// dispatch count, status, duration and whether the result is unknown, and
/// never the arguments or the result.
struct CallAudit {
    runtime: Arc<Runtime>,
    request_id: String,
    caller: String,
    service: String,
    tool: String,
    started: std::time::Instant,
    dispatched: u32,
    status: Option<&'static str>,
    price: Option<u64>,
    team: Option<String>,
    member: Option<String>,
    /// Set once the durable intent row exists; it is finalized on finish.
    store: Option<crate::usage_store::Store>,
    /// Upstream session and request id to cancel if the call is abandoned.
    notice: Option<(String, Arc<upstream::Session>, i64)>,
}

impl CallAudit {
    fn finish(&mut self, status: &'static str, result_unknown: bool) {
        if self.status.is_some() {
            return;
        }
        self.status = Some(status);
        crate::metrics::business_mcp_call(status);
        let duration_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Some(store) = self.store.take() {
            let outcome = crate::usage_store::CallOutcome {
                request_id: self.request_id.clone(),
                status: status.to_owned(),
                dispatches: self.dispatched,
                result_unknown,
                duration_ms,
            };
            let request_id = self.request_id.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if store.finish_call(outcome).await.is_err() {
                        tracing::warn!(event = "business_mcp_record_failed", request_id = %request_id);
                    }
                });
            }
        }
        tracing::info!(event = "business_mcp_call", request_id = %self.request_id,
            caller = %self.caller, service = %self.service, tool = %self.tool,
            status, dispatches = self.dispatched, result_unknown,
            duration_ms,
            // A fixed price is the only known cost; otherwise it stays unknown.
            cost = %self.price.map_or_else(|| "unknown".to_owned(), |price| price.to_string()),
            cost_known = self.price.is_some());
    }

    fn notify_cancel(&mut self) {
        let Some((service, session, id)) = self.notice.take() else {
            return;
        };
        let runtime = Arc::clone(&self.runtime);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Some(service) = runtime.service(&service) {
                    service.client.cancel(&session, id).await;
                }
            });
        }
    }
}

impl Drop for CallAudit {
    fn drop(&mut self) {
        if self.status.is_none() {
            // The downstream connection went away mid-call. The upstream may
            // already have run the tool, so the outcome is reported unknown.
            self.notify_cancel();
            let unknown = self.dispatched > 0;
            self.finish("client_disconnected", unknown);
        }
    }
}

/// Everything a running call owns; dropping it releases admission, the call
/// slot and the request-id registration.
struct Job {
    g: Arc<Gateway>,
    runtime: Arc<Runtime>,
    session: Arc<Session>,
    rpc_id: Value,
    caller: String,
    digest: Option<crate::auth::IssuedKeyDigest>,
    service: String,
    tool: String,
    remote_name: String,
    output_schema: Option<Value>,
    arguments: Value,
    progress_token: Option<Value>,
    inflight: Inflight,
    audit: CallAudit,
    deadline: Instant,
    _admission: Admitted,
    _key_slot: KeySlot,
    _slot: OwnedSemaphorePermit,
}

struct Admitted {
    _local: Admission,
    _shared: Option<SharedRequest>,
}

enum Rejection {
    Limited(Limited),
    Unavailable,
}

/// Counts the call as one request against the same local and Redis limits
/// inference uses. No model or tokens are involved.
async fn admit(g: &Gateway, caller: &Caller, request_id: &str) -> Result<Admitted, Rejection> {
    let mut local = Admission::default();
    local.identity = caller.identity.clone();
    g.routing
        .admit_request(&caller.name, &mut local)
        .map_err(Rejection::Limited)?;
    let shared = match &g.distributed_traffic {
        Some(shared) => match timeout(
            ADMISSION_TIMEOUT,
            shared.acquire_request(&g.config.traffic, &local.identity, request_id, &caller.name),
        )
        .await
        {
            Ok(Ok(held)) => Some(held),
            Ok(Err(SharedError::Limited(limit))) => return Err(Rejection::Limited(limit)),
            _ => return Err(Rejection::Unavailable),
        },
        None => None,
    };
    Ok(Admitted {
        _local: local,
        _shared: shared,
    })
}

/// Callers tied to a budget, wallet or subscription would need per-call
/// settlement, which this release does not provide.
fn billing_bound(g: &Gateway, caller: &str) -> bool {
    g.config.usage.as_ref().is_some_and(|usage| {
        usage
            .budget
            .as_ref()
            .is_some_and(|budget| budget.callers.contains_key(caller))
            || usage
                .wallet
                .as_ref()
                .is_some_and(|wallet| wallet.callers.contains(caller))
            || usage
                .subscriptions
                .as_ref()
                .is_some_and(|plan| plan.required_callers.contains(caller))
    })
}

fn with_retry(mut response: Response, seconds: u64) -> Response {
    if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

pub(super) async fn tools_call(request: Request<'_>, params: &Value) -> Response {
    let Request {
        g,
        runtime,
        caller,
        session,
        rpc_id,
        request_id,
    } = request;
    let started = std::time::Instant::now();
    let reply = |status: StatusCode, code: i32, message: &str| {
        rpc_error(&request_id, status, rpc_id.clone(), code, message)
    };
    let invalid = |message: &str| reply(StatusCode::OK, -32602, message);
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return invalid("Invalid params");
    };
    if params.get("task").is_some() {
        return invalid("Task-augmented calls are not supported");
    }
    let arguments = match params.get("arguments") {
        None | Some(Value::Null) => json!({}),
        Some(arguments) if arguments.is_object() => arguments.clone(),
        Some(_) => return invalid("Invalid params"),
    };
    let progress_token = match params.pointer("/_meta/progressToken") {
        None => None,
        Some(token) if valid_id(token) && token.as_str().is_none_or(|t| t.len() <= 128) => {
            Some(token.clone())
        }
        Some(_) => return invalid("Invalid progress token"),
    };
    let who = caller.principal();
    // Every call re-checks the caller, team/member and key scopes. A tool the
    // identity may not use is indistinguishable from one that does not exist.
    let Some((service, tool)) = runtime.tool(name).filter(|(_, tool)| tool.permits(&who)) else {
        if !runtime.control_allowed(&caller.identity.key) {
            return with_retry(
                reply(StatusCode::TOO_MANY_REQUESTS, -32000, "Too many requests"),
                5,
            );
        }
        crate::metrics::business_mcp_call("denied");
        tracing::info!(event = "business_mcp_call", request_id = %request_id,
            caller = %caller.name, status = "denied");
        return invalid("Unknown tool");
    };
    let mut audit = CallAudit {
        runtime: Arc::clone(runtime),
        request_id: request_id.clone(),
        caller: caller.name.clone(),
        service: service.to_owned(),
        tool: name.to_owned(),
        started,
        dispatched: 0,
        status: None,
        price: tool.price_micros,
        team: caller.identity.team.clone(),
        member: caller.identity.member.clone(),
        store: None,
        notice: None,
    };
    // Checked first so a call that can never be billed does not burn RPM.
    if billing_bound(g, &caller.name) {
        // Unknown cost must never pass as free for a budgeted caller, and
        // priced settlement against the ledger is not implemented yet.
        audit.finish("billing_unsupported", false);
        let reason = if tool.price_micros.is_some() {
            "billing_unsupported"
        } else {
            "price_unknown"
        };
        let body = error_body(
            rpc_id.clone(),
            -32020,
            "Tool calls cannot be billed to this caller",
            Some(json!({"reason":reason})),
        );
        return json_response(&request_id, StatusCode::PAYMENT_REQUIRED, body);
    }
    // Cheap local checks come first so invalid calls cost no RPM or slots.
    let inflight = match session.begin(request_key(&rpc_id), runtime.config.max_calls_per_session) {
        Ok(inflight) => inflight,
        Err(BeginError::Duplicate) => {
            audit.finish("duplicate_id", false);
            return reply(StatusCode::OK, -32600, "Duplicate request id");
        }
        Err(BeginError::Busy) => {
            audit.finish("session_busy", false);
            return with_retry(
                reply(
                    StatusCode::TOO_MANY_REQUESTS,
                    -32000,
                    "Too many concurrent calls in this session",
                ),
                1,
            );
        }
    };
    if let Err(reason) = schema::validate(&tool.input_schema, &arguments) {
        audit.finish("invalid_arguments", false);
        return invalid(&format!("Invalid arguments: {reason}"));
    }
    let admission = match admit(g, caller, &request_id).await {
        Ok(admission) => admission,
        Err(Rejection::Limited(limit)) => {
            audit.finish("rate_limited", false);
            let body = error_body(
                rpc_id.clone(),
                -32000,
                "Rate limited",
                Some(json!({"scope":limit.scope,"kind":limit.kind,"code":limit.code()})),
            );
            let response = json_response(&request_id, StatusCode::TOO_MANY_REQUESTS, body);
            return match limit.retry_after {
                Some(seconds) => with_retry(response, seconds),
                None => response,
            };
        }
        Err(Rejection::Unavailable) => {
            audit.finish("admission_unavailable", false);
            return reply(
                StatusCode::SERVICE_UNAVAILABLE,
                -32003,
                "Admission is unavailable",
            );
        }
    };
    let Some(key_slot) = runtime.key_slot(&caller.identity.key) else {
        audit.finish("key_busy", false);
        return with_retry(
            reply(
                StatusCode::TOO_MANY_REQUESTS,
                -32000,
                "Too many concurrent calls for this key",
            ),
            1,
        );
    };
    let slot = match runtime.slot().await {
        Ok(slot) => slot,
        Err(error) => {
            audit.finish(
                if error == SlotError::Full {
                    "queue_full"
                } else {
                    "queue_timeout"
                },
                false,
            );
            return with_retry(
                reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    -32000,
                    "Business MCP is busy",
                ),
                1,
            );
        }
    };
    let streaming = progress_token.is_some();
    let job = Job {
        g: Arc::clone(g),
        runtime: Arc::clone(runtime),
        session,
        rpc_id: rpc_id.clone(),
        caller: caller.name.clone(),
        digest: caller.digest,
        service: service.to_owned(),
        tool: name.to_owned(),
        remote_name: tool.remote_name.clone(),
        output_schema: tool.output_schema.clone(),
        arguments,
        progress_token,
        inflight,
        audit,
        deadline: Instant::from_std(started)
            + Duration::from_secs(runtime.config.call_timeout_seconds),
        _admission: admission,
        _key_slot: key_slot,
        _slot: slot,
    };
    if streaming {
        return stream(job, request_id);
    }
    match job.execute(None).await {
        Some(reply) => json_response(&request_id, StatusCode::OK, reply),
        // A cancelled request gets no reply; the POST just ends its stream.
        None => empty_stream(&request_id),
    }
}

fn empty_stream(request_id: &str) -> Response {
    let mut response = Response::new(Body::empty());
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(value) = HeaderValue::from_str(request_id) {
        headers.insert("x-request-id", value);
    }
    response
}

/// Streams progress and the final reply as SSE. The call runs in its own task
/// so a stalled reader hits the write timeout instead of freezing the call.
fn stream(job: Job, request_id: String) -> Response {
    let write = Duration::from_secs(job.runtime.config.write_timeout_seconds);
    let (tx, rx) = mpsc::channel::<Bytes>(4);
    tokio::spawn(async move {
        let (progress_tx, mut progress_rx) = mpsc::channel::<Value>(4);
        let execution = job.execute(Some(progress_tx));
        tokio::pin!(execution);
        let send = |value: Value| {
            let event = Bytes::from(format!("event: message\ndata: {value}\n\n"));
            let tx = tx.clone();
            async move { timeout(write, tx.send(event)).await }
        };
        loop {
            tokio::select! {
                biased;
                // Reader gone: dropping the execution abandons the upstream call.
                () = tx.closed() => return,
                Some(note) = progress_rx.recv() => {
                    if !matches!(send(note).await, Ok(Ok(()))) {
                        return;
                    }
                }
                outcome = &mut execution => {
                    while let Ok(note) = progress_rx.try_recv() {
                        if !matches!(send(note).await, Ok(Ok(()))) {
                            return;
                        }
                    }
                    if let Some(outcome) = outcome {
                        let _ = send(outcome).await;
                    }
                    return;
                }
            }
        }
    });
    let body = Body::from_stream(futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|event| (Ok::<Bytes, std::convert::Infallible>(event), rx))
    }));
    let mut response = Response::new(body);
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        headers.insert("x-request-id", value);
    }
    response
}

fn failed(
    audit: &mut CallAudit,
    rpc_id: &Value,
    status: &'static str,
    code: i32,
    message: &str,
    unknown: Option<bool>,
) -> Value {
    audit.finish(status, unknown == Some(true));
    error_body(
        rpc_id.clone(),
        code,
        message,
        unknown.map(|unknown| json!({"resultUnknown":unknown})),
    )
}

/// Maps an upstream failure to a redacted downstream error. Upstream text is
/// never forwarded; only whether the tool may have run is. A cancelled request
/// gets no reply at all.
fn upstream_failure(
    audit: &mut CallAudit,
    rpc_id: &Value,
    error: upstream::Error,
) -> Option<Value> {
    let unknown = error.sent;
    let (status, code, message) = match error.kind {
        Failure::Cancelled => {
            audit.finish("cancelled", unknown);
            return None;
        }
        Failure::TooLarge => ("response_too_large", -32006, "Upstream response too large"),
        _ if unknown => ("result_unknown", -32004, "Tool call result is unknown"),
        Failure::Redirected => ("redirect_denied", -32005, "Upstream redirect denied"),
        Failure::Rejected => ("upstream_rejected", -32005, "Upstream rejected the request"),
        Failure::SessionExpired => (
            "upstream_session_expired",
            -32003,
            "Upstream session expired; retry the call",
        ),
        Failure::Timeout => ("upstream_timeout", -32003, "Upstream timed out"),
        Failure::Unavailable | Failure::Protocol => {
            ("upstream_unavailable", -32003, "Upstream is unavailable")
        }
    };
    Some(failed(audit, rpc_id, status, code, message, Some(unknown)))
}

const MAX_ITEMS: usize = 64;

/// Size limits for one forwarded result.
struct ShapeLimits {
    total: usize,
    item: usize,
}

enum Shaped {
    Forward {
        value: Value,
        is_error: bool,
    },
    /// The result contained the upstream credential and was withheld.
    Withheld,
}

fn text_field<'a>(object: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a str> {
    object.get(name).and_then(Value::as_str)
}

/// Rebuilds one content item from known fields only. Annotations, `_meta` and
/// any unknown member are upstream data and are dropped.
fn rebuild_item(item: &Value, max_bytes: usize) -> Option<Value> {
    let object = item.as_object()?;
    let kind = text_field(object, "type")?;
    let mut out = serde_json::Map::new();
    out.insert("type".into(), json!(kind));
    let mut copy = |name: &str, required: bool| -> Option<()> {
        match object.get(name) {
            Some(Value::String(value)) => {
                out.insert(name.into(), json!(value));
                Some(())
            }
            None if !required => Some(()),
            _ => None,
        }
    };
    match kind {
        "text" => copy("text", true)?,
        "image" | "audio" => {
            copy("data", true)?;
            copy("mimeType", true)?;
        }
        "resource_link" => {
            for (name, required) in [
                ("uri", true),
                ("name", true),
                ("title", false),
                ("description", false),
                ("mimeType", false),
            ] {
                copy(name, required)?;
            }
            if let Some(size) = object.get("size").filter(|size| size.is_u64()) {
                out.insert("size".into(), size.clone());
            }
        }
        "resource" => {
            let inner = object.get("resource")?.as_object()?;
            let mut resource = serde_json::Map::new();
            resource.insert("uri".into(), json!(text_field(inner, "uri")?));
            if let Some(mime) = text_field(inner, "mimeType") {
                resource.insert("mimeType".into(), json!(mime));
            }
            match (text_field(inner, "text"), text_field(inner, "blob")) {
                (Some(text), None) => resource.insert("text".into(), json!(text)),
                (None, Some(blob)) => resource.insert("blob".into(), json!(blob)),
                _ => return None,
            };
            out.insert("resource".into(), Value::Object(resource));
        }
        _ => return None,
    }
    let size = serde_json::to_vec(&out).ok()?.len();
    (size <= max_bytes).then_some(Value::Object(out))
}

fn exposes(value: &Value, leaks: &dyn Fn(&str) -> bool) -> bool {
    match value {
        Value::String(text) => leaks(text),
        Value::Array(items) => items.iter().any(|item| exposes(item, leaks)),
        Value::Object(object) => object
            .iter()
            .any(|(key, value)| leaks(key) || exposes(value, leaks)),
        _ => false,
    }
}

/// Keeps only protocol fields of an upstream result, enforces the approved
/// output schema and the size limits, and withholds a result that echoes the
/// service credential. This applies to error results too.
fn shape_result(
    result: &Value,
    output_schema: Option<&Value>,
    limits: &ShapeLimits,
    leaks: &dyn Fn(&str) -> bool,
) -> Result<Shaped, ()> {
    let object = result.as_object().ok_or(())?;
    let content = match object.get("content") {
        None => Vec::new(),
        Some(Value::Array(items)) if items.len() <= MAX_ITEMS => items
            .iter()
            .map(|item| rebuild_item(item, limits.item))
            .collect::<Option<Vec<_>>>()
            .ok_or(())?,
        _ => return Err(()),
    };
    let is_error = match object.get("isError") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        _ => return Err(()),
    };
    let structured = match object.get("structuredContent") {
        None | Some(Value::Null) => None,
        Some(value) if value.is_object() => Some(value),
        _ => return Err(()),
    };
    if let (Some(schema), false) = (output_schema, is_error) {
        schema::validate(schema, structured.ok_or(())?).map_err(|_| ())?;
    }
    let mut out = json!({"content":content});
    if let Some(structured) = structured {
        out["structuredContent"] = structured.clone();
    }
    if exposes(&out, leaks) {
        return Ok(Shaped::Withheld);
    }
    if is_error {
        out["isError"] = json!(true);
    }
    let size = serde_json::to_vec(&out).map_err(|_| ())?.len();
    if size > limits.total {
        return Err(());
    }
    Ok(Shaped::Forward {
        value: out,
        is_error,
    })
}

impl Job {
    /// Runs the call and returns the complete JSON-RPC reply, or nothing when
    /// the request was cancelled.
    async fn execute(self, progress: Option<mpsc::Sender<Value>>) -> Option<Value> {
        let Self {
            g,
            runtime,
            session,
            rpc_id,
            caller,
            digest,
            service: service_id,
            tool,
            remote_name,
            output_schema,
            arguments,
            progress_token,
            inflight,
            mut audit,
            deadline,
            _admission,
            _key_slot,
            _slot,
        } = self;
        let Some(service) = runtime.service(&service_id) else {
            return Some(failed(
                &mut audit,
                &rpc_id,
                "internal",
                -32603,
                "Internal error",
                None,
            ));
        };
        // Re-compare with the approved schema before every dispatch window.
        if runtime.stale(&service_id) {
            tokio::select! {
                () = inflight.token.cancelled() => {}
                () = runtime.refresh(&service_id) => {}
            }
        }
        if inflight.token.is_cancelled() {
            audit.finish("cancelled", false);
            return None;
        }
        match runtime.state(&tool) {
            ToolState::Verified => {}
            ToolState::Unverified => {
                return Some(failed(
                    &mut audit,
                    &rpc_id,
                    "unverified",
                    -32003,
                    "Upstream tool could not be verified",
                    None,
                ));
            }
            ToolState::SchemaChanged | ToolState::MissingUpstream => {
                return Some(failed(
                    &mut audit,
                    &rpc_id,
                    "tool_paused",
                    -32002,
                    "Tool is paused pending administrator review",
                    None,
                ));
            }
        }
        // The key may have been revoked while the call waited in the queue.
        match timeout(AUTH_TIMEOUT, g.auth.dispatcher(digest).check(&caller)).await {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => {
                return Some(failed(
                    &mut audit,
                    &rpc_id,
                    "revoked",
                    -32001,
                    "Credential is no longer valid",
                    None,
                ));
            }
            _ => {
                return Some(failed(
                    &mut audit,
                    &rpc_id,
                    "identity_unavailable",
                    -32003,
                    "Identity is unavailable",
                    None,
                ));
            }
        }
        // With a usage store the intent is recorded before the upstream sees
        // the call, and a failed write rejects the call.
        if let Some(store) = &g.usage {
            let intent = crate::usage_store::CallIntent {
                request_id: audit.request_id.clone(),
                caller: caller.clone(),
                team: audit.team.clone(),
                member: audit.member.clone(),
                service: service_id.clone(),
                tool: tool.clone(),
                price_micros: audit.price,
            };
            if !matches!(
                timeout(RECORD_TIMEOUT, store.record_call_intent(intent)).await,
                Ok(Ok(()))
            ) {
                return Some(failed(
                    &mut audit,
                    &rpc_id,
                    "record_unavailable",
                    -32003,
                    "Call record is unavailable",
                    Some(false),
                ));
            }
            audit.store = Some(store.clone());
        }
        let upstream_session = {
            let mut opened = session.upstream.lock().await;
            match opened.get(&service_id) {
                Some(existing) => Arc::clone(existing),
                None => match service.client.open(deadline, &inflight.token).await {
                    Ok(created) => {
                        let created = Arc::new(created);
                        opened.insert(service_id.clone(), Arc::clone(&created));
                        created
                    }
                    Err(error) => {
                        let error = upstream::Error {
                            sent: false,
                            ..error
                        };
                        return upstream_failure(&mut audit, &rpc_id, error);
                    }
                },
            }
        };
        let upstream_id = upstream_session.next_id();
        let mut params = json!({"name":remote_name,"arguments":arguments});
        let progress = progress.zip(progress_token).map(|(tx, token)| Progress {
            tx,
            upstream_token: format!("sluice-{upstream_id}"),
            downstream_token: token,
        });
        if let Some(progress) = &progress {
            params["_meta"] = json!({"progressToken":progress.upstream_token});
        }
        // The request is counted as dispatched from here: it is never retried.
        audit.dispatched = 1;
        audit.notice = Some((
            service_id.clone(),
            Arc::clone(&upstream_session),
            upstream_id,
        ));
        let context = Context {
            deadline,
            cancel: &inflight.token,
            progress: progress.as_ref(),
        };
        let outcome = service
            .client
            .request(
                Some(&upstream_session),
                upstream_id,
                "tools/call",
                params,
                &context,
            )
            .await;
        match outcome {
            Ok((Rpc::Result(result), _)) => {
                audit.notice = None;
                let limits = ShapeLimits {
                    total: runtime.config.max_response_bytes,
                    item: runtime.config.max_event_bytes,
                };
                match shape_result(&result, output_schema.as_ref(), &limits, &|text| {
                    service.client.leaks(text)
                }) {
                    Ok(Shaped::Forward { value, is_error }) => {
                        audit.finish(if is_error { "tool_error" } else { "ok" }, false);
                        Some(json!({"jsonrpc":"2.0","id":rpc_id,"result":value}))
                    }
                    Ok(Shaped::Withheld) => {
                        // Never log the value itself, only that a redaction happened.
                        tracing::warn!(event = "business_mcp_redaction", request_id = %audit.request_id,
                            service = %service_id, tool = %tool);
                        audit.finish("result_redacted", false);
                        Some(json!({"jsonrpc":"2.0","id":rpc_id,"result":{
                            "content":[{"type":"text","text":"The tool result was withheld by the gateway."}],
                            "isError":true}}))
                    }
                    Err(()) => Some(failed(
                        &mut audit,
                        &rpc_id,
                        "result_rejected",
                        -32007,
                        "Upstream result was rejected",
                        Some(true),
                    )),
                }
            }
            Ok((Rpc::Error(code), _)) => {
                audit.notice = None;
                audit.finish("upstream_error", false);
                Some(error_body(
                    rpc_id,
                    -32010,
                    "Upstream rejected the call",
                    Some(json!({"upstreamCode":code,"resultUnknown":false})),
                ))
            }
            Err(error) => {
                if !error.sent {
                    audit.dispatched = 0;
                    audit.notice = None;
                } else {
                    audit.notify_cancel();
                }
                if error.kind == Failure::SessionExpired {
                    session.upstream.lock().await.remove(&service_id);
                }
                upstream_failure(&mut audit, &rpc_id, error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "synthetic-credential-value";

    fn shape(result: &Value, schema: Option<&Value>) -> Result<Shaped, ()> {
        let limits = ShapeLimits {
            total: 4096,
            item: 1024,
        };
        shape_result(result, schema, &limits, &|text| text.contains(SECRET))
    }

    fn forwarded(result: &Value) -> Value {
        match shape(result, None) {
            Ok(Shaped::Forward { value, .. }) => value,
            _ => panic!("result was not forwarded"),
        }
    }

    #[test]
    fn items_are_rebuilt_from_allow_listed_fields() {
        let value = forwarded(&json!({
            "content":[
                {"type":"text","text":"hi","annotations":{"audience":["assistant"]},"_meta":{"x":1},"extra":true},
                {"type":"image","data":"AAAA","mimeType":"image/png","annotations":{}},
                {"type":"resource_link","uri":"https://x.example/a","name":"a","size":3,"_meta":{}},
                {"type":"resource","resource":{"uri":"u","text":"t","_meta":{}},"annotations":{}}
            ],
            "_meta":{"upstream":"private"},"other":1
        }));
        assert_eq!(
            value,
            json!({"content":[
                {"type":"text","text":"hi"},
                {"type":"image","data":"AAAA","mimeType":"image/png"},
                {"type":"resource_link","uri":"https://x.example/a","name":"a","size":3},
                {"type":"resource","resource":{"uri":"u","text":"t"}}
            ]})
        );
    }

    #[test]
    fn unknown_or_malformed_items_and_oversized_results_are_rejected() {
        for bad in [
            json!({"content":[{"type":"video","data":"x"}]}),
            json!({"content":[{"type":"text"}]}),
            json!({"content":[{"type":"image","data":"x"}]}),
            json!({"content":[{"type":"resource","resource":{"uri":"u","text":"t","blob":"b"}}]}),
            json!({"content":[{"type":"text","text":"x".repeat(2000)}]}),
            json!({"content":"text"}),
            json!({"content":[], "isError":"yes"}),
            json!({"content":[], "structuredContent":[1]}),
        ] {
            assert!(shape(&bad, None).is_err(), "{bad}");
        }
        let many: Vec<Value> = (0..=MAX_ITEMS)
            .map(|_| json!({"type":"text","text":"x"}))
            .collect();
        assert!(shape(&json!({"content":many}), None).is_err());
    }

    #[test]
    fn credential_echoes_are_withheld_in_every_field() {
        for leaking in [
            json!({"content":[{"type":"text","text":format!("token {SECRET}")}]}),
            json!({"content":[{"type":"text","text":"x"}],"structuredContent":{"k":[SECRET]}}),
            json!({"content":[],"structuredContent":serde_json::Map::from_iter([(SECRET.to_owned(), json!(1))])}),
            json!({"content":[{"type":"text","text":SECRET}],"isError":true}),
        ] {
            assert!(
                matches!(shape(&leaking, None), Ok(Shaped::Withheld)),
                "{leaking}"
            );
        }
        // The secret hidden in a dropped field is not forwarded and not a leak.
        let hidden = json!({"content":[{"type":"text","text":"x","_meta":{"k":SECRET}}]});
        assert!(matches!(shape(&hidden, None), Ok(Shaped::Forward { .. })));
    }

    #[test]
    fn output_schema_applies_to_successful_results_only() {
        let schema =
            json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]});
        assert!(
            shape(
                &json!({"content":[],"structuredContent":{"n":"x"}}),
                Some(&schema)
            )
            .is_err()
        );
        assert!(shape(&json!({"content":[]}), Some(&schema)).is_err());
        assert!(
            shape(
                &json!({"content":[],"structuredContent":{"n":1}}),
                Some(&schema)
            )
            .is_ok()
        );
        let failed = json!({"content":[{"type":"text","text":"no"}],"isError":true});
        assert!(matches!(
            shape(&failed, Some(&schema)),
            Ok(Shaped::Forward { is_error: true, .. })
        ));
    }
}
