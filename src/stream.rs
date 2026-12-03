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
    Data(Bytes, Option<Value>),
    Done(Bytes),
}

fn parse_event(raw: &[u8], alias: &str) -> io::Result<ParsedEvent> {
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
    if joined == "[DONE]" {
        other.push_str("data: [DONE]\n\n");
        return Ok(ParsedEvent::Done(Bytes::from(other)));
    }
    let mut value: Value = serde_json::from_str(&joined)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid SSE JSON"))?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "SSE JSON must be an object"))?;
    if object.contains_key("error") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "upstream SSE error",
        ));
    }
    if object.contains_key("model") {
        object.insert("model".into(), Value::String(alias.to_owned()));
    }
    let usage = object.get("usage").filter(|v| v.is_object()).cloned();
    other.push_str("data: ");
    other.push_str(&serde_json::to_string(&value).map_err(io::Error::other)?);
    other.push_str("\n\n");
    Ok(ParsedEvent::Data(Bytes::from(other), usage))
}

pub async fn relay(
    response: reqwest::Response,
    mut audit: crate::audit::Audit,
    alias: String,
    deadline: Instant,
    first_deadline: Instant,
) -> Result<Body, (Box<crate::audit::Audit>, u16)> {
    let mut reader = EventReader::new(response);
    let first_deadline = deadline.min(first_deadline);
    let mut prefix = Vec::new();
    let first = loop {
        match reader.next(first_deadline).await {
            Ok(Some(raw)) => match parse_event(&raw, &alias) {
                Ok(ParsedEvent::Keepalive(bytes)) => {
                    if prefix.len() + bytes.len() > MAX_EVENT_BYTES {
                        return Err((Box::new(audit), 502));
                    }
                    prefix.extend_from_slice(&bytes);
                }
                Ok(ParsedEvent::Data(bytes, usage)) => break (bytes, usage),
                _ => return Err((Box::new(audit), 502)),
            },
            Ok(None) => return Err((Box::new(audit), 502)),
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
        yield Ok::<Bytes, io::Error>(first.0);
        loop {
            let result = match reader.next(deadline).await {
                Ok(Some(raw)) => parse_event(&raw, &alias),
                Ok(None) => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "upstream ended without [DONE]")),
                Err(error) => Err(error),
            };
            match result {
                Ok(ParsedEvent::Keepalive(bytes)) => yield Ok(bytes),
                Ok(ParsedEvent::Data(bytes, usage)) => {
                    if let Some(usage) = usage.as_ref() { audit.usage(usage); }
                    yield Ok(bytes);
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
        let ParsedEvent::Data(bytes, usage) = parse_event(raw, "public").unwrap() else {
            panic!()
        };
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
        assert_eq!(usage.unwrap()["total_tokens"], 3);
    }

    #[test]
    fn handles_keepalive_done_and_invalid_data() {
        let ParsedEvent::Keepalive(bytes) =
            parse_event(b": private\nx-private: secret\n\n", "a").unwrap()
        else {
            panic!()
        };
        assert_eq!(&bytes[..], b": keepalive\n\n");
        let ParsedEvent::Data(bytes, _) = parse_event(
            b": secret\nx-private: secret\nevent: message\ndata: {}\n\n",
            "a",
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(&bytes[..], b"event: message\ndata: {}\n\n");
        assert!(matches!(
            parse_event(b"data: [DONE]\n\n", "a").unwrap(),
            ParsedEvent::Done(_)
        ));
        assert!(parse_event(b"data: not-json\n\n", "a").is_err());
        assert!(parse_event(b"data: {\"error\":{}}\n\n", "a").is_err());
    }
}
