mod chat_to_responses;
mod responses_to_chat;
mod stream_to_chat;
mod stream_to_responses;

use crate::protocol::Operation;
use serde_json::Value;

pub struct Bridge {
    pub operation: Operation,
    pub body: Value,
    pub include_usage: bool,
}

impl Bridge {
    pub fn request(operation: Operation, body: &Value) -> Option<Self> {
        let streaming = body.get("stream").and_then(Value::as_bool) == Some(true);
        let mut copy = body.clone();
        let include_usage = if let Some(options) = copy.as_object_mut()?.remove("stream_options") {
            let fields = options.as_object()?;
            if operation != Operation::Chat
                || !streaming
                || fields.keys().any(|k| k != "include_usage")
            {
                return None;
            }
            fields.get("include_usage")?.as_bool()?
        } else {
            false
        };
        if streaming {
            copy["stream"] = Value::Bool(false);
        }
        let (operation, mut body) = match operation {
            Operation::Chat => (
                Operation::Responses,
                chat_to_responses::request(&copy).ok()?,
            ),
            Operation::Responses if copy.get("store").and_then(Value::as_bool) == Some(false) => {
                (Operation::Chat, responses_to_chat::request(&copy).ok()?)
            }
            _ => return None,
        };
        if streaming {
            body["stream"] = Value::Bool(true);
            if operation == Operation::Chat {
                body["stream_options"] = serde_json::json!({"include_usage":true});
            }
        }
        Some(Self {
            operation,
            body,
            include_usage,
        })
    }

    pub fn reply(operation: Operation, body: &Value, alias: &str) -> Result<Value, ()> {
        match operation {
            Operation::Chat => chat_to_responses::reply(body, alias),
            Operation::Responses => responses_to_chat::reply(body, alias),
            _ => Err(()),
        }
    }
}

pub struct BridgeStream(StreamingConversion);

enum StreamingConversion {
    ToChat(Box<stream_to_chat::ToChat>),
    ToResponses(Box<stream_to_responses::ToResponses>),
}

impl BridgeStream {
    pub fn new(operation: Operation, alias: String, include_usage: bool) -> Self {
        Self(match operation {
            Operation::Chat => StreamingConversion::ToChat(Box::new(stream_to_chat::ToChat::new(
                alias,
                include_usage,
            ))),
            Operation::Responses => StreamingConversion::ToResponses(Box::new(
                stream_to_responses::ToResponses::new(alias),
            )),
            _ => unreachable!("non-OpenAI conversion"),
        })
    }

    pub fn feed(&mut self, value: Option<&Value>) -> Result<Vec<Value>, ()> {
        match &mut self.0 {
            StreamingConversion::ToChat(adapter) => adapter.feed(value.ok_or(())?),
            StreamingConversion::ToResponses(adapter) => adapter.feed(value),
        }
    }
}
