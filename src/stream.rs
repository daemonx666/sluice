use crate::{bridge::BridgeStream, protocol::Operation, response_context::ResponseContext};
use std::{io, time::Duration};

use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, header},
};
use bytes::Bytes;
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

const MAX_EVENT_BYTES: usize = 1024 * 1024;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

struct EventReader {
    response: reqwest::Response,
    chunk: Bytes,
    offset: usize,
    event: Vec<u8>,
    line_start: usize,
}

impl EventReader {
    fn new(response: reqwest::Response) -> Self {
        Self {
            response,
            chunk: Bytes::new(),
            offset: 0,
            event: Vec::new(),
            line_start: 0,
        }
    }

    async fn next(&mut self, deadline: Instant) -> io::Result<Option<Vec<u8>>> {
        loop {
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "upstream stream timed out",
                ));
            }
            if self.offset == self.chunk.len() {
                let until = deadline.min(Instant::now() + IDLE_TIMEOUT);
                let next = timeout_at(until, self.response.chunk())
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "upstream stream timed out")
                    })?
                    .map_err(|_| io::Error::other("upstream stream failed"))?;
                match next {
                    Some(chunk) if chunk.is_empty() => continue,
                    Some(chunk) => self.chunk = chunk,
                    None => {
                        return if self.event.is_empty() {
                            Ok(None)
                        } else {
                            Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "incomplete SSE event",
                            ))
                        };
                    }
                }
                self.offset = 0;
            }
            let byte = self.chunk[self.offset];
            self.offset += 1;
            self.event.push(byte);
            if self.event.len() > MAX_EVENT_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "SSE event too large",
                ));
            }
            if byte == b'\n' {
                let line = &self.event[self.line_start..self.event.len() - 1];
                let blank = line.is_empty() || line == b"\r";
                self.line_start = self.event.len();
                if blank {
                    self.line_start = 0;
                    return Ok(Some(std::mem::take(&mut self.event)));
                }
            }
        }
    }
}

enum ParsedEvent {
    Keepalive(Bytes),
    Data(String, Value, Option<u16>, bool),
    Done(Bytes),
}

fn parse_event(raw: &[u8], alias: &str, operation: Operation) -> io::Result<ParsedEvent> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid SSE UTF-8"))?;
    let mut data = Vec::new();
    let mut other = String::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() {
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        if field == "data" {
            data.push(value);
        } else if matches!(field, "event" | "id" | "retry") {
            other.push_str(line);
            other.push('\n');
        }
    }
    if data.is_empty() {
        if other.is_empty() {
            return Ok(ParsedEvent::Keepalive(Bytes::from_static(
                b": keepalive\n\n",
            )));
        }
        other.push('\n');
        return Ok(ParsedEvent::Keepalive(Bytes::from(other)));
    }
    let joined = data.join("\n");
    if joined == "[DONE]" && operation == Operation::Chat {
        other.push_str("data: [DONE]\n\n");
        return Ok(ParsedEvent::Done(Bytes::from(other)));
    }
    let mut value: Value = serde_json::from_str(&joined)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid SSE JSON"))?;
    if !value.is_object()
        || operation.stream_error(&value)
        || other.lines().any(|line| {
            line.strip_prefix("event:")
                .is_some_and(|v| v.trim() == "error")
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid upstream SSE event",
        ));
    }
    let end = operation.stream_end(&value);
    let gemini_finished = operation.gemini_finished(&value);
    if end == Some(502)
        && let Some(error) = value.pointer_mut("/response/error")
        && !error.is_null()
    {
        *error = serde_json::json!({"code":"upstream_response_failed","message":"upstream_response_failed"});
    }
    operation.rewrite_reply(&mut value, alias);
    Ok(ParsedEvent::Data(other, value, end, gemini_finished))
}

fn encode_event(mut prefix: String, value: &Value) -> io::Result<Bytes> {
    prefix.push_str("data: ");
    prefix.push_str(&serde_json::to_string(value).map_err(io::Error::other)?);
    prefix.push_str("\n\n");
    Ok(Bytes::from(prefix))
}

pub(crate) fn has_first_content(operation: Operation, value: &Value) -> bool {
    fn nonempty(value: Option<&Value>) -> bool {
        value.and_then(Value::as_str).is_some_and(|s| !s.is_empty())
    }
    match operation {
        Operation::Chat => value
            .get("choices")
            .and_then(Value::as_array)
            .is_some_and(|choices| {
                choices.iter().any(|choice| {
                    nonempty(choice.pointer("/delta/content"))
                        || choice
                            .pointer("/delta/tool_calls")
                            .and_then(Value::as_array)
                            .is_some_and(|calls| {
                                calls
                                    .iter()
                                    .any(|call| nonempty(call.pointer("/function/arguments")))
                            })
                })
            }),
        Operation::Responses => {
            matches!(
                value.get("type").and_then(Value::as_str),
                Some("response.output_text.delta" | "response.function_call_arguments.delta")
            ) && nonempty(value.get("delta"))
        }
        Operation::Messages => {
            value.get("type").and_then(Value::as_str) == Some("content_block_delta")
                && match value.pointer("/delta/type").and_then(Value::as_str) {
                    Some("text_delta") => nonempty(value.pointer("/delta/text")),
                    Some("input_json_delta") => nonempty(value.pointer("/delta/partial_json")),
                    _ => false,
                }
        }
        Operation::GeminiStream => value
            .get("candidates")
            .and_then(Value::as_array)
            .is_some_and(|candidates| {
                candidates.iter().any(|candidate| {
                    candidate
                        .pointer("/content/parts")
                        .and_then(Value::as_array)
                        .is_some_and(|parts| {
                            parts.iter().any(|part| {
                                part.get("thought") != Some(&Value::Bool(true))
                                    && (nonempty(part.get("text"))
                                        || part
                                            .pointer("/functionCall/args")
                                            .and_then(Value::as_object)
                                            .is_some_and(|args| !args.is_empty()))
                            })
                        })
                })
            }),
        Operation::BedrockConverseStream => {
            nonempty(value.pointer("/delta/text"))
                || nonempty(value.pointer("/delta/toolUse/input"))
        }
        _ => false,
    }
}

async fn next_event(
    reader: &mut EventReader,
    deadline: Instant,
    alias: &str,
    operation: Operation,
    context: &mut ResponseContext,
    audit: &mut crate::audit::Audit,
) -> io::Result<Option<ParsedEvent>> {
    let Some(raw) = reader.next(deadline).await? else {
        return Ok(None);
    };
    let mut event = parse_event(&raw, alias, operation)?;
    if let ParsedEvent::Data(_, value, _, _) = &mut event {
        if has_first_content(operation, value) {
            audit.first_content();
        }
        match timeout_at(deadline, context.apply_reply(value)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                audit.suppress_upstream_penalty();
                return Err(io::Error::other("response store unavailable"));
            }
            Err(_) => {
                audit.suppress_upstream_penalty();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "response store timed out",
                ));
            }
        }
    }
    Ok(Some(event))
}

pub(crate) async fn finish_usage(
    audit: &mut crate::audit::Audit,
    status: u16,
    outcome: &str,
) -> Result<(), io::Error> {
    audit
        .finish_durable(status, outcome)
        .await
        .map_err(|_| io::Error::other("usage persistence unavailable"))
}

fn native_stream_usage(
    operation: Operation,
    value: &Value,
    claude: &mut serde_json::Map<String, Value>,
) -> Option<Value> {
    if operation != Operation::Messages {
        return operation.usage(value);
    }
    let kind = value.get("type").and_then(Value::as_str)?;
    let usage = match kind {
        "message_start" => value.pointer("/message/usage"),
        "message_delta" => value.get("usage"),
        _ => return None,
    };
    if let Some(usage) = usage {
        if let Some(fields) = usage.as_object() {
            for key in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ] {
                if let Some(value) = fields.get(key) {
                    claude.insert(key.into(), value.clone());
                }
            }
        } else {
            for key in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ] {
                claude.insert(key.into(), Value::Null);
            }
        }
    }
    if kind == "message_delta"
        && value
            .pointer("/delta/stop_reason")
            .and_then(Value::as_str)
            .is_some()
        && usage.and_then(|v| v.get("output_tokens")).is_none()
    {
        claude.insert("output_tokens".into(), Value::Null);
    }
    operation.usage(&serde_json::json!({"type":"message","usage":claude}))
}

pub async fn relay(
    response: reqwest::Response,
    mut audit: crate::audit::Audit,
    alias: String,
    deadline: Instant,
    first_deadline: Instant,
    operation: Operation,
    mut context: ResponseContext,
) -> Result<Body, (Box<crate::audit::Audit>, u16)> {
    let mut reader = EventReader::new(response);
    let mut claude_usage = serde_json::Map::new();
    let first_deadline = deadline.min(first_deadline);
    let mut prefix = Vec::new();
    let first = loop {
        match next_event(
            &mut reader,
            first_deadline,
            &alias,
            operation,
            &mut context,
            &mut audit,
        )
        .await
        {
            Ok(Some(ParsedEvent::Keepalive(bytes))) => {
                if prefix.len() + bytes.len() > MAX_EVENT_BYTES {
                    return Err((Box::new(audit), 502));
                }
                prefix.extend_from_slice(&bytes);
            }
            Ok(Some(ParsedEvent::Data(prefix, value, end, gemini_finished))) => {
                let bytes = encode_event(prefix, &value);
                // JSON Values received here have already been parsed and contain no non-finite numbers.
                match bytes {
                    Ok(bytes) => {
                        break (
                            bytes,
                            native_stream_usage(operation, &value, &mut claude_usage),
                            end,
                            gemini_finished,
                        );
                    }
                    Err(_) => return Err((Box::new(audit), 502)),
                }
            }
            Ok(_) => return Err((Box::new(audit), 502)),
            Err(error) => {
                return Err((
                    Box::new(audit),
                    if error.kind() == io::ErrorKind::TimedOut {
                        504
                    } else {
                        502
                    },
                ));
            }
        }
    };
    audit.first_byte();
    if let Some(usage) = first.1.as_ref() {
        audit.usage(usage);
    }
    let stream = async_stream::stream! {
        if !prefix.is_empty() {
            yield Ok::<Bytes, io::Error>(Bytes::from(prefix));
        }
        if let Some(status) = first.2 {
            if let Err(error) = finish_usage(&mut audit, status, if status == 200 { "success" } else { "stream_error" }).await {
                yield Err(error);
                return;
            }
            yield Ok::<Bytes, io::Error>(first.0);
            return;
        }
        yield Ok::<Bytes, io::Error>(first.0);
        let mut gemini_finished = first.3;
        loop {
            let result = match next_event(&mut reader,deadline,&alias,operation,&mut context,&mut audit).await {
                Ok(Some(event)) => Ok(event),
                Ok(None) if gemini_finished => {
                    if let Err(error) = finish_usage(&mut audit, 200, "success").await { yield Err(error); }
                    break;
                }
                Ok(None) => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "upstream ended without a terminal event")),
                Err(error) => Err(error),
            };
            match result {
                Ok(ParsedEvent::Keepalive(bytes)) => yield Ok(bytes),
                Ok(ParsedEvent::Data(prefix,value,end,finished)) => {
                    let bytes = match encode_event(prefix,&value) {
                        Ok(bytes) => bytes,
                        Err(error) => { audit.finish(502,"stream_error"); yield Err(error); break; }
                    };
                    let usage=native_stream_usage(operation,&value,&mut claude_usage);
                    gemini_finished |= finished;
                    if let Some(usage) = usage.as_ref() { audit.usage(usage); }
                    if let Some(status) = end
                        && let Err(error) = finish_usage(&mut audit, status, if status == 200 { "success" } else { "stream_error" }).await
                    {
                        yield Err(error);
                        break;
                    }
                    yield Ok(bytes);
                    if end.is_some() { break; }
                }
                Ok(ParsedEvent::Done(bytes)) => {
                    if let Err(error) = finish_usage(&mut audit, 200, "success").await { yield Err(error); break; }
                    yield Ok(bytes);
                    break;
                }
                Err(error) => {
                    let status = if error.kind() == io::ErrorKind::TimedOut { 504 } else { 502 };
                    audit.finish(status, "stream_error");
                    yield Err(error);
                    break;
                }
            }
        }
    };
    Ok(Body::from_stream(stream))
}

struct ConvertedReader {
    reader: EventReader,
    alias: String,
    upstream: Operation,
    adapter: BridgeStream,
}

fn valid_response_failure(raw: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(raw) else {
        return false;
    };
    let data = text
        .lines()
        .filter_map(|line| {
            line.strip_prefix("data:")
                .map(|v| v.strip_prefix(' ').unwrap_or(v))
        })
        .collect::<Vec<_>>()
        .join("\n");
    let Ok(value) = serde_json::from_str::<Value>(&data) else {
        return false;
    };
    value
        .pointer("/response/error/code")
        .and_then(Value::as_str)
        .is_some_and(|v| !v.is_empty())
        && value
            .pointer("/response/error/message")
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty())
}

impl ConvertedReader {
    async fn next(
        &mut self,
        deadline: Instant,
        audit: &mut crate::audit::Audit,
    ) -> io::Result<(Bytes, bool)> {
        loop {
            let raw = self.reader.next(deadline).await?;
            let (value, terminal) = match raw {
                None if self.upstream == Operation::GeminiStream => (None, true),
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "upstream conversion ended without a terminal event",
                    ));
                }
                Some(raw) => match parse_event(&raw, &self.alias, self.upstream)? {
                    ParsedEvent::Keepalive(_) => continue,
                    ParsedEvent::Done(_) => (None, true),
                    ParsedEvent::Data(_, value, status, _) => {
                        if status == Some(502) {
                            if let Some(usage) = self.upstream.usage(&value) {
                                audit.usage(&usage);
                            }
                            if valid_response_failure(&raw)
                                && let Some(usage) = self.adapter.terminal_usage(Some(&value))
                            {
                                audit.validated_terminal_usage(&usage);
                            }
                            return Err(io::Error::other("upstream conversion failed"));
                        }
                        (Some(value), status.is_some())
                    }
                },
            };
            if value
                .as_ref()
                .is_some_and(|value| has_first_content(self.upstream, value))
            {
                audit.first_content();
            }
            if self.upstream != Operation::Messages
                && let Some(usage) = value.as_ref().and_then(|value| self.upstream.usage(value))
            {
                audit.usage(&usage);
            }
            let result = self.adapter.feed(value.as_ref());
            if self.upstream == Operation::Messages {
                if let Some(usage) = self.adapter.authoritative_usage() {
                    audit.usage(&usage);
                }
                if result.is_err() {
                    if let Some(raw) = value
                        .as_ref()
                        .and_then(|value| self.upstream.usage(value))
                        .and_then(|v| v.as_object().cloned())
                    {
                        let invalid: serde_json::Map<String, Value> = raw
                            .into_iter()
                            .filter_map(|(key, value)| {
                                value
                                    .as_u64()
                                    .is_none_or(|n| n > i64::MAX as u64)
                                    .then_some((key, Value::Null))
                            })
                            .collect();
                        audit.usage(&Value::Object(invalid));
                    }
                    if value.as_ref().is_some_and(|event| {
                        event.get("type").and_then(Value::as_str) == Some("message_delta")
                    }) {
                        audit.usage(&serde_json::json!({"completion_tokens": null}));
                    }
                }
            }
            if let Some(usage) = self.adapter.completed_terminal_usage() {
                audit.validated_terminal_usage(&usage);
            }
            let events = result.map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unsupported upstream conversion event",
                )
            })?;
            let mut bytes = Vec::new();
            for event in events {
                let prefix = if matches!(
                    self.adapter.output(),
                    Operation::Responses | Operation::Messages
                ) {
                    let kind = event
                        .get("type")
                        .and_then(Value::as_str)
                        .ok_or_else(|| io::Error::other("missing conversion event type"))?;
                    format!("event: {kind}\n")
                } else {
                    String::new()
                };
                bytes.extend_from_slice(&encode_event(prefix, &event)?);
            }
            if terminal && self.adapter.output() == Operation::Chat {
                bytes.extend_from_slice(b"data: [DONE]\n\n");
            }
            if !bytes.is_empty() || terminal {
                return Ok((Bytes::from(bytes), terminal));
            }
        }
    }
}

pub async fn relay_bridged(
    response: reqwest::Response,
    mut audit: crate::audit::Audit,
    alias: String,
    deadline: Instant,
    first_deadline: Instant,
    upstream: Operation,
    adapter: BridgeStream,
) -> Result<Body, (Box<crate::audit::Audit>, u16)> {
    let mut reader = ConvertedReader {
        reader: EventReader::new(response),
        alias,
        upstream,
        adapter,
    };
    let first = match reader.next(first_deadline.min(deadline), &mut audit).await {
        Ok(first) => first,
        Err(error) => return Err((Box::new(audit), stream_error_status(&error))),
    };
    audit.first_byte();
    let stream = async_stream::stream! {
        let mut next=first;
        loop {
            let (bytes, done)=next;
            if done && let Err(error) = finish_usage(&mut audit, 200, "success").await {
                yield Err(error);
                break;
            }
            yield Ok::<Bytes,io::Error>(bytes);
            if done { break; }
            match reader.next(deadline,&mut audit).await {
                Ok(event) => next=event,
                Err(error) => { audit.finish(stream_error_status(&error),"stream_error"); yield Err(error); break; }
            }
        }
    };
    Ok(Body::from_stream(stream))
}

pub fn audio_content_type(headers: &HeaderMap) -> Option<HeaderValue> {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let kind = value
        .to_str()
        .ok()?
        .split(';')
        .next()?
        .trim()
        .to_ascii_lowercase();
    matches!(
        kind.as_str(),
        "audio/mpeg"
            | "audio/mp3"
            | "audio/ogg"
            | "audio/opus"
            | "audio/aac"
            | "audio/mp4"
            | "audio/flac"
            | "audio/x-flac"
            | "audio/wav"
            | "audio/wave"
            | "audio/x-wav"
            | "audio/vnd.wave"
            | "audio/pcm"
            | "audio/l16"
            | "application/ogg"
            | "application/octet-stream"
    )
    .then(|| value.clone())
}

async fn binary_chunk(
    response: &mut reqwest::Response,
    deadline: Instant,
) -> io::Result<Option<Bytes>> {
    loop {
        let chunk = timeout_at(deadline, response.chunk())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "upstream binary stream timed out")
            })?
            .map_err(|_| io::Error::other("upstream binary stream failed"))?;
        match chunk {
            Some(chunk) if chunk.is_empty() => continue,
            chunk => return Ok(chunk),
        }
    }
}

pub enum BinaryStreamKind {
    Audio,
    JobArtifact,
}

pub async fn relay_binary(
    mut response: reqwest::Response,
    mut audit: crate::audit::Audit,
    deadline: Instant,
    first_deadline: Instant,
    max_bytes: usize,
    kind: BinaryStreamKind,
) -> Result<Body, (Box<crate::audit::Audit>, u16)> {
    if response
        .content_length()
        .is_some_and(|size| size > max_bytes as u64)
    {
        return Err((Box::new(audit), 502));
    }
    let first = match binary_chunk(&mut response, first_deadline).await {
        Ok(Some(bytes)) if bytes.len() <= max_bytes => bytes,
        Ok(_) => return Err((Box::new(audit), 502)),
        Err(error) => return Err((Box::new(audit), stream_error_status(&error))),
    };
    audit.first_byte();
    let stream = async_stream::stream! {
        let mut remaining = max_bytes - first.len();
        yield Ok::<Bytes, io::Error>(first);
        loop {
            match binary_chunk(&mut response, deadline.min(Instant::now() + IDLE_TIMEOUT)).await {
                Ok(Some(bytes)) if bytes.len() <= remaining => {
                    remaining -= bytes.len();
                    yield Ok(bytes);
                }
                Ok(None) => {
                    if let Err(error) = finish_usage(&mut audit, 200, "success").await { yield Err(error); }
                    break;
                }
                Ok(Some(_)) => {
                    audit.finish(502, match kind {
                        BinaryStreamKind::Audio => "audio_too_large",
                        BinaryStreamKind::JobArtifact => "job_artifact_too_large",
                    });
                    yield Err(io::Error::new(io::ErrorKind::InvalidData, "upstream binary stream too large"));
                    break;
                }
                Err(error) => {
                    audit.finish(stream_error_status(&error), match kind {
                        BinaryStreamKind::Audio => "audio_stream_error",
                        BinaryStreamKind::JobArtifact => "job_artifact_stream_error",
                    });
                    yield Err(error);
                    break;
                }
            }
        }
    };
    Ok(Body::from_stream(stream))
}

fn stream_error_status(error: &io::Error) -> u16 {
    if error.kind() == io::ErrorKind::TimedOut {
        504
    } else {
        502
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_claude_usage_merges_only_start_and_delta() {
        let mut state = serde_json::Map::new();
        let start = serde_json::json!({"type":"message_start","message":{"usage":{"input_tokens":3,"output_tokens":0,"cache_read_input_tokens":1}}});
        assert_eq!(
            native_stream_usage(Operation::Messages, &start, &mut state).unwrap()["prompt_tokens"],
            4
        );
        for kind in [
            "ping",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "message_stop",
        ] {
            let fake = serde_json::json!({"type":kind,"usage":{"input_tokens":999,"output_tokens":0,"cache_read_input_tokens":"bad"}});
            assert!(native_stream_usage(Operation::Messages, &fake, &mut state).is_none());
        }
        let delta = serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":5,"output_tokens":2}});
        let result = native_stream_usage(Operation::Messages, &delta, &mut state).unwrap();
        assert_eq!(result["prompt_tokens"], 6);
        assert_eq!(result["completion_tokens"], 2);
        assert_eq!(result["cached_input_tokens"], 1);
        let bad = serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{}});
        assert_eq!(
            native_stream_usage(Operation::Messages, &bad, &mut state).unwrap()["completion_tokens"],
            Value::Null
        );
    }

    #[test]
    fn first_content_ignores_metadata_and_recognises_native_deltas() {
        use serde_json::json;
        assert!(!has_first_content(
            Operation::Chat,
            &json!({"choices":[{"delta":{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":""}}]}}]})
        ));
        assert!(has_first_content(
            Operation::Chat,
            &json!({"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"{"}}]}}]})
        ));
        assert!(has_first_content(
            Operation::Responses,
            &json!({"type":"response.output_text.delta","delta":"hello"})
        ));
        assert!(!has_first_content(
            Operation::Responses,
            &json!({"type":"response.reasoning_text.delta","delta":"hidden"})
        ));
        assert!(has_first_content(
            Operation::Messages,
            &json!({"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"{"}})
        ));
        assert!(!has_first_content(
            Operation::GeminiStream,
            &json!({"candidates":[{"content":{"parts":[{"thought":true,"text":"hidden"}]}}]})
        ));
        assert!(!has_first_content(
            Operation::Messages,
            &json!({"type":"message_start","message":{"content":[],"usage":{"input_tokens":3,"output_tokens":1}}})
        ));
        assert!(has_first_content(
            Operation::Messages,
            &json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}})
        ));
        assert!(!has_first_content(
            Operation::GeminiStream,
            &json!({"usageMetadata":{"promptTokenCount":3}})
        ));
        assert!(has_first_content(
            Operation::GeminiStream,
            &json!({"candidates":[{"content":{"parts":[{"text":"hello"}]}}]})
        ));
        assert!(has_first_content(
            Operation::BedrockConverseStream,
            &json!({"delta":{"toolUse":{"input":"{"}}})
        ));
    }

    #[test]
    fn rewrites_model_and_preserves_tool_delta_and_usage() {
        let raw = b": heartbeat\r\ndata: {\"model\":\"private\",\r\ndata: \"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0}]}}],\"usage\":{\"total_tokens\":3}}\r\n\r\n";
        let ParsedEvent::Data(prefix, value, _, _) =
            parse_event(raw, "public", Operation::Chat).unwrap()
        else {
            panic!()
        };
        let bytes = encode_event(prefix, &value).unwrap();
        let output = std::str::from_utf8(&bytes).unwrap();
        assert!(!output.contains(": heartbeat"));
        let json: Value = serde_json::from_str(
            output
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(json["model"], "public");
        assert_eq!(json["choices"][0]["delta"]["tool_calls"][0]["index"], 0);
        assert_eq!(Operation::Chat.usage(&value).unwrap()["total_tokens"], 3);
    }

    #[test]
    fn handles_keepalive_done_and_invalid_data() {
        let ParsedEvent::Keepalive(bytes) =
            parse_event(b": private\nx-private: secret\n\n", "a", Operation::Chat).unwrap()
        else {
            panic!()
        };
        assert_eq!(&bytes[..], b": keepalive\n\n");
        let ParsedEvent::Data(prefix, value, _, _) = parse_event(
            b": secret\nx-private: secret\nevent: message\ndata: {}\n\n",
            "a",
            Operation::Chat,
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(
            &encode_event(prefix, &value).unwrap()[..],
            b"event: message\ndata: {}\n\n"
        );
        assert!(matches!(
            parse_event(b"data: [DONE]\n\n", "a", Operation::Chat).unwrap(),
            ParsedEvent::Done(_)
        ));
        assert!(parse_event(b"data: not-json\n\n", "a", Operation::Chat).is_err());
        assert!(parse_event(b"data: {\"error\":{}}\n\n", "a", Operation::Chat).is_err());
    }
}
