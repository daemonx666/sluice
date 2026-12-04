//! Streamable HTTP client for configured upstream MCP endpoints.
//!
//! The client only ever talks to the endpoint an administrator registered,
//! sends the service credential (never a caller token), does not follow
//! redirects and does not retry. Every failure records whether the request
//! may have reached the upstream, so a lost `tools/call` result is reported
//! as unknown instead of being replayed.
use crate::mcp_http::{LATEST, SUPPORTED, valid_id};
use bytes::Bytes;
use futures_util::StreamExt as _;
use reqwest::{
    StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicI64, Ordering},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{Instant, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;

const MAX_LIST_PAGES: usize = 20;
const MAX_LIST_TOOLS: usize = 1000;
const MAX_SESSION_ID: usize = 256;
const MAX_REFUSED_REQUESTS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The endpoint answered with a redirect, which is never followed.
    Redirected,
    /// The upstream refused the request before running anything.
    Rejected,
    Unavailable,
    Protocol,
    TooLarge,
    Timeout,
    Cancelled,
    /// The upstream no longer knows the session; nothing was executed.
    SessionExpired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Error {
    pub kind: Failure,
    /// True when the request may have reached the upstream.
    pub sent: bool,
}

fn fail(kind: Failure, sent: bool) -> Error {
    Error { kind, sent }
}

#[derive(Clone, Copy)]
pub(crate) struct Bounds {
    pub response_bytes: usize,
    pub event_bytes: usize,
    pub stream_bytes: usize,
    pub idle: Duration,
    pub write: Duration,
    pub max_progress: usize,
}

pub(crate) struct Session {
    pub id: Option<String>,
    pub version: &'static str,
    next: AtomicI64,
}

impl Session {
    pub fn next_id(&self) -> i64 {
        self.next.fetch_add(1, Ordering::AcqRel)
    }
}

/// The part of a JSON-RPC reply the proxy acts on. Upstream error text is
/// dropped: only the numeric code survives.
#[derive(Debug, PartialEq)]
pub(crate) enum Rpc {
    Result(Value),
    Error(i64),
}

/// Maps upstream progress notifications back to the downstream token.
pub(crate) struct Progress {
    pub tx: mpsc::Sender<Value>,
    pub upstream_token: String,
    pub downstream_token: Value,
}

pub(crate) struct Context<'a> {
    pub deadline: Instant,
    pub cancel: &'a CancellationToken,
    pub progress: Option<&'a Progress>,
}

pub(crate) struct Client {
    http: reqwest::Client,
    endpoint: Url,
    credential: String,
    bounds: Bounds,
}

impl Client {
    pub fn new(http: reqwest::Client, endpoint: Url, credential: String, bounds: Bounds) -> Self {
        Self {
            http,
            endpoint,
            credential,
            bounds,
        }
    }

    fn authorization(&self) -> Result<HeaderValue, Error> {
        let mut value = HeaderValue::from_str(&format!("Bearer {}", self.credential))
            .map_err(|_| fail(Failure::Rejected, false))?;
        value.set_sensitive(true);
        Ok(value)
    }

    fn post(&self, session: Option<&Session>) -> Result<reqwest::RequestBuilder, Error> {
        let mut request = self
            .http
            .post(self.endpoint.clone())
            .header(AUTHORIZATION, self.authorization()?)
            .header(ACCEPT, "application/json, text/event-stream");
        if let Some(session) = session {
            request = request.header("mcp-protocol-version", session.version);
            if let Some(id) = &session.id {
                request = request.header("mcp-session-id", id.as_str());
            }
        }
        Ok(request)
    }

    async fn send(
        request: reqwest::RequestBuilder,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<reqwest::Response, Error> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(fail(Failure::Cancelled, true)),
            sent = timeout_at(deadline, request.send()) => match sent {
                Err(_) => Err(fail(Failure::Timeout, true)),
                Ok(Err(error)) => Err(classify(&error)),
                Ok(Ok(response)) => Ok(response),
            },
        }
    }

    /// Sends one JSON-RPC request and waits for its reply, forwarding mapped
    /// progress notifications from an SSE reply while it waits.
    pub async fn request(
        &self,
        session: Option<&Session>,
        id: i64,
        method: &str,
        params: Value,
        context: &Context<'_>,
    ) -> Result<(Rpc, Option<String>), Error> {
        let body = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        let request = self.post(session)?.json(&body);
        let response = Self::send(request, context.deadline, context.cancel).await?;
        let status = response.status();
        if status.is_redirection() {
            // The endpoint already received the request, so the call may have
            // run; the redirect itself is never followed.
            return Err(fail(Failure::Redirected, true));
        }
        if status == StatusCode::NOT_FOUND && session.is_some_and(|s| s.id.is_some()) {
            return Err(fail(Failure::SessionExpired, false));
        }
        if status.is_client_error() {
            return Err(fail(Failure::Rejected, false));
        }
        if status.is_server_error() {
            return Err(fail(Failure::Unavailable, true));
        }
        if status != StatusCode::OK {
            return Err(fail(Failure::Protocol, true));
        }
        let session_id = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= MAX_SESSION_ID
                    && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
            })
            .map(str::to_owned);
        let kind = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(|value| value.to_ascii_lowercase())
            .unwrap_or_default();
        let rpc = if kind.starts_with("application/json") {
            self.read_json(response, id, context).await?
        } else if kind.starts_with("text/event-stream") {
            self.read_sse(response, id, context, session).await?
        } else {
            return Err(fail(Failure::Protocol, true));
        };
        Ok((rpc, session_id))
    }

    async fn read_json(
        &self,
        response: reqwest::Response,
        id: i64,
        context: &Context<'_>,
    ) -> Result<Rpc, Error> {
        let mut stream = Box::pin(response.bytes_stream());
        let mut body = Vec::new();
        while let Some(chunk) = next(&mut stream, context, self.bounds.idle).await? {
            if body.len() + chunk.len() > self.bounds.response_bytes {
                return Err(fail(Failure::TooLarge, true));
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| fail(Failure::Protocol, true))?;
        reply(&value, id)
    }

    async fn read_sse(
        &self,
        response: reqwest::Response,
        id: i64,
        context: &Context<'_>,
        session: Option<&Session>,
    ) -> Result<Rpc, Error> {
        let mut stream = Box::pin(response.bytes_stream());
        let mut parser = SseParser::new(self.bounds.event_bytes, self.bounds.stream_bytes);
        let mut forwarded = 0;
        let mut refused = 0;
        while let Some(chunk) = next(&mut stream, context, self.bounds.idle).await? {
            let events = parser
                .push(&chunk)
                .map_err(|()| fail(Failure::TooLarge, true))?;
            for event in events {
                if event.is_empty() {
                    continue;
                }
                let message: Value =
                    serde_json::from_slice(&event).map_err(|_| fail(Failure::Protocol, true))?;
                if let Some(method) = message.get("method").and_then(Value::as_str) {
                    // No client capability was declared, so a server request
                    // gets a "method not found" reply (a bounded number of
                    // times); other notifications are dropped.
                    if let Some(request_id) = message.get("id").filter(|id| valid_id(id)) {
                        refused += 1;
                        if refused <= MAX_REFUSED_REQUESTS {
                            self.refuse(session, request_id, context).await;
                        }
                        continue;
                    }
                    if method == "notifications/progress"
                        && message.get("id").is_none()
                        && let Some(progress) = context.progress
                    {
                        forward_progress(progress, &message, &mut forwarded, &self.bounds).await?;
                    }
                    continue;
                }
                return reply(&message, id);
            }
        }
        Err(fail(Failure::Protocol, true))
    }

    /// Answers an upstream-initiated request with a JSON-RPC error.
    async fn refuse(&self, session: Option<&Session>, id: &Value, context: &Context<'_>) {
        let body = json!({"jsonrpc":"2.0","id":id,
            "error":{"code":-32601,"message":"Method not found"}});
        let Ok(request) = self.post(session) else {
            return;
        };
        let deadline = context
            .deadline
            .min(Instant::now() + Duration::from_secs(2));
        let _ = Self::send(request.json(&body), deadline, context.cancel).await;
    }

    /// True when `text` contains the service credential.
    pub fn leaks(&self, text: &str) -> bool {
        text.contains(&self.credential)
    }

    pub async fn notify(
        &self,
        session: &Session,
        method: &str,
        params: Option<Value>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let mut body = json!({"jsonrpc":"2.0","method":method});
        if let Some(params) = params {
            body["params"] = params;
        }
        let request = self.post(Some(session))?.json(&body);
        let response = Self::send(request, deadline, &CancellationToken::new()).await?;
        match response.status() {
            StatusCode::OK | StatusCode::ACCEPTED | StatusCode::NO_CONTENT => Ok(()),
            status if status.is_redirection() => Err(fail(Failure::Redirected, true)),
            status if status.is_client_error() => Err(fail(Failure::Rejected, false)),
            _ => Err(fail(Failure::Unavailable, true)),
        }
    }

    /// Opens an upstream session: initialize, then the initialized notice.
    pub async fn open(
        &self,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<Session, Error> {
        let context = Context {
            deadline,
            cancel,
            progress: None,
        };
        let params = json!({"protocolVersion":LATEST,"capabilities":{},
            "clientInfo":{"name":"sluice","version":env!("CARGO_PKG_VERSION")}});
        let (rpc, id) = self
            .request(None, 1, "initialize", params, &context)
            .await?;
        let Rpc::Result(result) = rpc else {
            self.close_id(id).await;
            return Err(fail(Failure::Rejected, false));
        };
        let version = result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .and_then(|version| SUPPORTED.iter().copied().find(|v| *v == version));
        let tools = result
            .pointer("/capabilities/tools")
            .is_some_and(Value::is_object);
        let (Some(version), true) = (version, tools) else {
            self.close_id(id).await;
            return Err(fail(Failure::Protocol, false));
        };
        let session = Session {
            id,
            version,
            next: AtomicI64::new(2),
        };
        if let Err(error) = self
            .notify(&session, "notifications/initialized", None, deadline)
            .await
        {
            self.close(&session).await;
            return Err(error);
        }
        Ok(session)
    }

    /// Ends an upstream session that was created but never handed out.
    async fn close_id(&self, id: Option<String>) {
        self.close(&Session {
            id,
            version: LATEST,
            next: AtomicI64::new(2),
        })
        .await;
    }

    /// Best-effort termination; the upstream may already have dropped it.
    pub async fn close(&self, session: &Session) {
        let Some(id) = &session.id else {
            return;
        };
        let Ok(authorization) = self.authorization() else {
            return;
        };
        let request = self
            .http
            .delete(self.endpoint.clone())
            .header(AUTHORIZATION, authorization)
            .header("mcp-protocol-version", session.version)
            .header("mcp-session-id", id.as_str());
        let _ = timeout(Duration::from_secs(2), request.send()).await;
    }

    pub async fn cancel(&self, session: &Session, upstream_id: i64) {
        let params = json!({"requestId":upstream_id,"reason":"downstream request cancelled"});
        let deadline = Instant::now() + Duration::from_secs(2);
        let _ = self
            .notify(session, "notifications/cancelled", Some(params), deadline)
            .await;
    }

    /// Lists the upstream tools for drift detection, bounded in pages and size.
    pub async fn list_tools(
        &self,
        session: &Session,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, Error> {
        let context = Context {
            deadline,
            cancel,
            progress: None,
        };
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = BTreeSet::new();
        let mut bytes = 0_usize;
        for _ in 0..MAX_LIST_PAGES {
            let params = cursor
                .as_ref()
                .map_or_else(|| json!({}), |cursor| json!({"cursor":cursor}));
            let id = session.next_id();
            let (rpc, _) = self
                .request(Some(session), id, "tools/list", params, &context)
                .await?;
            let Rpc::Result(result) = rpc else {
                return Err(fail(Failure::Rejected, false));
            };
            let page = result
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| fail(Failure::Protocol, false))?;
            bytes = bytes.saturating_add(serde_json::to_vec(page).map_or(usize::MAX, |v| v.len()));
            if bytes > self.bounds.stream_bytes {
                return Err(fail(Failure::TooLarge, false));
            }
            tools.extend(page.iter().cloned());
            if tools.len() > MAX_LIST_TOOLS {
                return Err(fail(Failure::TooLarge, false));
            }
            match result.get("nextCursor") {
                None | Some(Value::Null) => return Ok(tools),
                Some(Value::String(next)) if next.len() <= 1024 && seen.insert(next.clone()) => {
                    cursor = Some(next.clone());
                }
                _ => return Err(fail(Failure::Protocol, false)),
            }
        }
        Err(fail(Failure::TooLarge, false))
    }
}

fn classify(error: &reqwest::Error) -> Error {
    // Connect and builder failures happen before any byte reaches the peer.
    let before_send = error.is_connect() || error.is_builder();
    let kind = if error.is_timeout() {
        Failure::Timeout
    } else {
        Failure::Unavailable
    };
    fail(kind, !before_send)
}

async fn next<S>(
    stream: &mut S,
    context: &Context<'_>,
    idle: Duration,
) -> Result<Option<Bytes>, Error>
where
    S: futures_util::Stream<Item = reqwest::Result<Bytes>> + Unpin,
{
    let limit = context.deadline.min(Instant::now() + idle);
    tokio::select! {
        biased;
        () = context.cancel.cancelled() => Err(fail(Failure::Cancelled, true)),
        item = timeout_at(limit, stream.next()) => match item {
            Err(_) => Err(fail(Failure::Timeout, true)),
            Ok(None) => Ok(None),
            Ok(Some(Ok(chunk))) => Ok(Some(chunk)),
            Ok(Some(Err(_))) => Err(fail(Failure::Unavailable, true)),
        },
    }
}

fn reply(value: &Value, id: i64) -> Result<Rpc, Error> {
    let object = value
        .as_object()
        .ok_or_else(|| fail(Failure::Protocol, true))?;
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || object.get("id").and_then(Value::as_i64) != Some(id)
    {
        return Err(fail(Failure::Protocol, true));
    }
    match (object.get("result"), object.get("error")) {
        (Some(result), None) => Ok(Rpc::Result(result.clone())),
        (None, Some(error)) => Ok(Rpc::Error(
            error.get("code").and_then(Value::as_i64).unwrap_or(-32603),
        )),
        _ => Err(fail(Failure::Protocol, true)),
    }
}

async fn forward_progress(
    progress: &Progress,
    message: &Value,
    forwarded: &mut usize,
    bounds: &Bounds,
) -> Result<(), Error> {
    let params = message.get("params");
    let token_matches = params
        .and_then(|params| params.get("progressToken"))
        .and_then(Value::as_str)
        == Some(progress.upstream_token.as_str());
    let Some(number) = params
        .and_then(|params| params.get("progress"))
        .filter(|value| value.is_number())
        .filter(|_| token_matches)
    else {
        return Ok(());
    };
    *forwarded += 1;
    if *forwarded > bounds.max_progress {
        return Ok(());
    }
    let mut out = json!({"progressToken":progress.downstream_token,"progress":number});
    if let Some(total) = params
        .and_then(|params| params.get("total"))
        .filter(|value| value.is_number())
    {
        out["total"] = total.clone();
    }
    if let Some(text) = params
        .and_then(|params| params.get("message"))
        .and_then(Value::as_str)
    {
        out["message"] = json!(text.chars().take(512).collect::<String>());
    }
    let note = json!({"jsonrpc":"2.0","method":"notifications/progress","params":out});
    match timeout(bounds.write, progress.tx.send(note)).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(fail(Failure::Timeout, true)),
    }
}

/// Incremental Server-Sent Events parser with per-event and cumulative caps.
pub(crate) struct SseParser {
    line: Vec<u8>,
    data: Vec<u8>,
    has_data: bool,
    skip_lf: bool,
    max_event: usize,
    max_total: usize,
    total: usize,
}

impl SseParser {
    pub fn new(max_event: usize, max_total: usize) -> Self {
        Self {
            line: Vec::new(),
            data: Vec::new(),
            has_data: false,
            skip_lf: false,
            max_event,
            max_total,
            total: 0,
        }
    }

    /// Returns the data of every event completed by `chunk`.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, ()> {
        self.total = self.total.saturating_add(chunk.len());
        if self.total > self.max_total {
            return Err(());
        }
        let mut events = Vec::new();
        for &byte in chunk {
            if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
                continue;
            }
            match byte {
                b'\r' => {
                    self.skip_lf = true;
                    self.end_line(&mut events)?;
                }
                b'\n' => self.end_line(&mut events)?,
                _ => {
                    self.line.push(byte);
                    if self.line.len() > self.max_event {
                        return Err(());
                    }
                }
            }
        }
        Ok(events)
    }

    fn end_line(&mut self, events: &mut Vec<Vec<u8>>) -> Result<(), ()> {
        let line = std::mem::take(&mut self.line);
        if line.is_empty() {
            if self.has_data {
                if self.data.last() == Some(&b'\n') {
                    self.data.pop();
                }
                events.push(std::mem::take(&mut self.data));
                self.has_data = false;
            }
            return Ok(());
        }
        if line[0] == b':' {
            return Ok(());
        }
        let (field, value) = match line.iter().position(|b| *b == b':') {
            Some(index) => {
                let value = &line[index + 1..];
                (&line[..index], value.strip_prefix(b" ").unwrap_or(value))
            }
            None => (&line[..], &[][..]),
        };
        if field == b"data" {
            if self.data.len() + value.len() + 1 > self.max_event {
                return Err(());
            }
            self.data.extend_from_slice(value);
            self.data.push(b'\n');
            self.has_data = true;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_parser_handles_split_chunks_and_line_endings() {
        let mut parser = SseParser::new(1024, 4096);
        assert!(parser.push(b"data: {\"a\"").unwrap().is_empty());
        let events = parser.push(b":1}\r").unwrap();
        assert!(events.is_empty());
        let events = parser
            .push(b"\n\r\nid: 7\n: comment\ndata: x\ndata: y\n\n")
            .unwrap();
        assert_eq!(events, vec![b"{\"a\":1}".to_vec(), b"x\ny".to_vec()]);
    }

    #[test]
    fn sse_parser_bounds_events_and_total() {
        let mut parser = SseParser::new(8, 4096);
        assert!(parser.push(b"data: 123456789\n\n").is_err());
        let mut parser = SseParser::new(8, 8);
        assert!(parser.push(b"data: 1\n\ndata: 2\n\n").is_err());
        let mut parser = SseParser::new(1024, 4096);
        assert!(parser.push(&[b'x'; 2000]).is_err());
    }

    #[test]
    fn replies_must_match_the_upstream_request_id() {
        let ok = json!({"jsonrpc":"2.0","id":5,"result":{"a":1}});
        assert_eq!(reply(&ok, 5).unwrap(), Rpc::Result(json!({"a":1})));
        assert_eq!(reply(&ok, 6).unwrap_err().kind, Failure::Protocol);
        let error =
            json!({"jsonrpc":"2.0","id":5,"error":{"code":-32602,"message":"secret detail"}});
        assert_eq!(reply(&error, 5).unwrap(), Rpc::Error(-32602));
        let both = json!({"jsonrpc":"2.0","id":5,"result":{},"error":{}});
        assert!(reply(&both, 5).is_err());
    }
}
