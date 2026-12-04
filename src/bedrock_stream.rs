use crate::{audit::Audit, protocol::Operation};
use aws_smithy_eventstream::frame::read_message_from;
use axum::body::Body;
use bytes::{Buf, Bytes, BytesMut};
use serde_json::Value;
use std::{collections::HashSet, io, time::Duration};
use tokio::time::{Instant, timeout_at};

pub const CONTENT_TYPE: &str = "application/vnd.amazon.eventstream";
const FRAME_LIMIT: usize = 16 * 1024 * 1024;
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

struct Reader {
    response: reqwest::Response,
    pending: Bytes,
    received: usize,
    limit: usize,
    stopped: bool,
    metadata_seen: bool,
    invoke: bool,
    invoke_chunk_seen: bool,
}
struct Event {
    bytes: Bytes,
    stop: bool,
    metadata: bool,
    exception: Option<u16>,
    usage: Option<Value>,
    first_content: bool,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Bedrock event stream")
}
fn status(error: &io::Error) -> u16 {
    if error.kind() == io::ErrorKind::TimedOut {
        504
    } else {
        502
    }
}

fn parse_frame(frame: Bytes, invoke: bool) -> io::Result<Event> {
    if frame.len() < 16 {
        return Err(invalid());
    }
    let total = u32::from_be_bytes(frame[..4].try_into().map_err(|_| invalid())?) as usize;
    let header_length = u32::from_be_bytes(frame[4..8].try_into().map_err(|_| invalid())?) as usize;
    if total != frame.len() || header_length > total - 16 {
        return Err(invalid());
    }
    let message = read_message_from(frame.clone()).map_err(|_| invalid())?;
    let mut seen = HashSet::new();
    let mut kind = None;
    let mut event_type = None;
    let mut exception_type = None;
    let mut error_code = None;
    for header in message.headers() {
        let name = header.name().as_str();
        if !seen.insert(name) {
            return Err(invalid());
        }
        match name {
            ":message-type" => {
                kind = Some(header.value().as_string().map_err(|_| invalid())?.as_str())
            }
            ":event-type" => {
                event_type = Some(header.value().as_string().map_err(|_| invalid())?.as_str())
            }
            ":exception-type" => {
                exception_type = Some(header.value().as_string().map_err(|_| invalid())?.as_str())
            }
            ":error-code" => {
                error_code = Some(header.value().as_string().map_err(|_| invalid())?.as_str())
            }
            _ => {}
        }
    }
    let mut first_content = false;
    let (stop, metadata, exception, usage) = match kind {
        Some("event") => {
            let event_type = event_type.filter(|v| !v.is_empty()).ok_or_else(invalid)?;
            let payload: Value =
                serde_json::from_slice(message.payload()).map_err(|_| invalid())?;
            if !payload.is_object() {
                return Err(invalid());
            }
            if invoke {
                if event_type != "chunk" {
                    return Err(invalid());
                }
                return Ok(Event {
                    bytes: frame,
                    stop: false,
                    metadata: false,
                    exception: None,
                    usage: Operation::bedrock_invoke_chunk_usage(&payload),
                    first_content: false,
                });
            }
            first_content = event_type == "contentBlockDelta"
                && crate::stream::has_first_content(Operation::BedrockConverseStream, &payload);
            let usage = if event_type == "metadata" {
                Operation::BedrockConverseStream.usage(&payload)
            } else {
                None
            };
            (
                event_type == "messageStop",
                event_type == "metadata",
                None,
                usage,
            )
        }
        Some("exception") => {
            let code = exception_type
                .filter(|v| !v.is_empty())
                .ok_or_else(invalid)?;
            if !message.payload().is_empty()
                && !serde_json::from_slice::<Value>(message.payload()).is_ok_and(|v| v.is_object())
            {
                return Err(invalid());
            }
            let status = match code {
                "validationException" => 400,
                "throttlingException" => 429,
                "modelStreamErrorException" => 424,
                "serviceUnavailableException" => 503,
                _ => 502,
            };
            (false, false, Some(status), None)
        }
        Some("error") => {
            if error_code.is_none_or(str::is_empty) {
                return Err(invalid());
            }
            (false, false, Some(502), None)
        }
        _ => return Err(invalid()),
    };
    Ok(Event {
        bytes: frame,
        stop,
        metadata,
        exception,
        usage,
        first_content,
    })
}

impl Reader {
    fn new(response: reqwest::Response, limit: usize, invoke: bool) -> Self {
        Self {
            response,
            pending: Bytes::new(),
            received: 0,
            limit,
            stopped: false,
            metadata_seen: false,
            invoke,
            invoke_chunk_seen: false,
        }
    }
    async fn fill(
        &mut self,
        buf: &mut BytesMut,
        size: usize,
        deadline: Instant,
    ) -> io::Result<bool> {
        while buf.len() < size {
            if self.pending.is_empty() {
                let chunk = timeout_at(
                    deadline.min(Instant::now() + IDLE_TIMEOUT),
                    self.response.chunk(),
                )
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Bedrock stream timed out"))?
                .map_err(|_| io::Error::other("Bedrock stream failed"))?;
                match chunk {
                    Some(bytes) => {
                        self.received = self
                            .received
                            .checked_add(bytes.len())
                            .filter(|n| *n <= self.limit)
                            .ok_or_else(invalid)?;
                        self.pending = bytes;
                        if self.pending.is_empty() {
                            continue;
                        }
                    }
                    None => {
                        return if buf.is_empty() {
                            Ok(false)
                        } else {
                            Err(invalid())
                        };
                    }
                }
            }
            let len = (size - buf.len()).min(self.pending.len());
            buf.extend_from_slice(&self.pending[..len]);
            self.pending.advance(len);
        }
        Ok(true)
    }
    async fn next(&mut self, deadline: Instant) -> io::Result<Option<Event>> {
        let mut frame = BytesMut::with_capacity(12);
        if !self.fill(&mut frame, 12, deadline).await? {
            return if self.stopped || self.invoke_chunk_seen {
                Ok(None)
            } else {
                Err(invalid())
            };
        }
        let total = u32::from_be_bytes(frame[..4].try_into().map_err(|_| invalid())?) as usize;
        let headers = u32::from_be_bytes(frame[4..8].try_into().map_err(|_| invalid())?) as usize;
        if !(16..=FRAME_LIMIT.min(self.limit)).contains(&total) || headers > total - 16 {
            return Err(invalid());
        }
        if !self.fill(&mut frame, total, deadline).await? {
            return Err(invalid());
        }
        let event = parse_frame(frame.freeze(), self.invoke)?;
        if self.invoke && event.exception.is_none() {
            self.invoke_chunk_seen = true;
        }
        if self.stopped && !event.metadata && event.exception.is_none() {
            return Err(invalid());
        }
        if event.stop {
            self.stopped = true;
        }
        if event.metadata {
            if !self.stopped || self.metadata_seen {
                return Err(invalid());
            }
            self.metadata_seen = true;
        }
        Ok(Some(event))
    }
}

pub async fn relay(
    response: reqwest::Response,
    mut audit: Audit,
    deadline: Instant,
    first_deadline: Instant,
    limit: usize,
    invoke: bool,
) -> Result<Body, (Box<Audit>, u16)> {
    if limit < 16 || response.content_length().is_some_and(|n| n > limit as u64) {
        return Err((Box::new(audit), 502));
    }
    let mut reader = Reader::new(response, limit, invoke);
    let first = match reader.next(first_deadline.min(deadline)).await {
        Ok(Some(event)) => event,
        Ok(None) => return Err((Box::new(audit), 502)),
        Err(error) => return Err((Box::new(audit), status(&error))),
    };
    if first.first_content {
        audit.first_content();
    }
    audit.first_byte();
    let stream = async_stream::stream! {
        let mut current=first;
        loop {
            if current.first_content { audit.first_content(); }
            if let Some(usage)=&current.usage {audit.usage(usage);}
            if let Some(code)=current.exception {
                audit.finish(code,"bedrock_stream_exception");
                yield Ok::<Bytes,io::Error>(current.bytes);
                break;
            }
            yield Ok::<Bytes,io::Error>(current.bytes);
            match reader.next(deadline).await {
                Ok(Some(event))=>current=event,
                Ok(None)=>{
                    if let Err(error) = crate::stream::finish_usage(&mut audit, 200, "success").await { yield Err(error); }
                    break;
                }
                Err(error)=>{audit.finish(status(&error),"bedrock_stream_error");yield Err(error);break;}
            }
        }
    };
    Ok(Body::from_stream(stream))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Bytes {
        let hex = "000000420000003061c8e4ec0d3a6d6573736167652d747970650700056576656e740b3a6576656e742d7479706507000b6d65737361676553746f707b7d26405b2d";
        let data = hex
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        Bytes::from(data)
    }

    #[test]
    fn validates_crc_before_forwarding() {
        let frame = sample();
        assert!(parse_frame(frame.clone(), false).unwrap().stop);
        assert!(parse_frame(frame.clone(), true).is_err());
        let mut bad_prelude = frame.to_vec();
        bad_prelude[8] ^= 1;
        assert!(parse_frame(Bytes::from(bad_prelude), false).is_err());
        let mut bad_message = frame.to_vec();
        *bad_message.last_mut().unwrap() ^= 1;
        assert!(parse_frame(Bytes::from(bad_message), false).is_err());
        assert!(parse_frame(frame.slice(..frame.len() - 1), false).is_err());
    }
}
