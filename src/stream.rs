use crate::{protocol::Operation, response_context::ResponseContext};
use std::{io, time::Duration};

use axum::body::Body;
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

async fn next_event(
    reader: &mut EventReader,
    deadline: Instant,
    alias: &str,
    operation: Operation,
    context: &mut ResponseContext,
) -> io::Result<Option<ParsedEvent>> {
    let Some(raw) = reader.next(deadline).await? else {
        return Ok(None);
    };
    let mut event = parse_event(&raw, alias, operation)?;
    if let ParsedEvent::Data(_, value, _, _) = &mut event {
        timeout_at(deadline, context.apply_reply(value))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "response store timed out"))?
            .map_err(|_| io::Error::other("response store unavailable"))?;
    }
    Ok(Some(event))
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
    let first_deadline = deadline.min(first_deadline);
    let mut prefix = Vec::new();
    let first = loop {
        match next_event(&mut reader, first_deadline, &alias, operation, &mut context).await {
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
                    Ok(bytes) => break (bytes, operation.usage(&value), end, gemini_finished),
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
            audit.finish(status, if status == 200 { "success" } else { "stream_error" });
            yield Ok::<Bytes, io::Error>(first.0);
            return;
        }
        yield Ok::<Bytes, io::Error>(first.0);
        let mut gemini_finished = first.3;
        loop {
            let result = match next_event(&mut reader,deadline,&alias,operation,&mut context).await {
                Ok(Some(event)) => Ok(event),
                Ok(None) if gemini_finished => {
                    audit.finish(200, "success");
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
                    let usage=operation.usage(&value);
                    gemini_finished |= finished;
                    if let Some(usage) = usage.as_ref() { audit.usage(usage); }
                    if let Some(status) = end { audit.finish(status, if status == 200 { "success" } else { "stream_error" }); }
                    yield Ok(bytes);
                    if end.is_some() { break; }
                }
                Ok(ParsedEvent::Done(bytes)) => {
                    audit.finish(200, "success");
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

#[cfg(test)]
mod tests {
    use super::*;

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
