mod chat_to_responses;
mod responses_to_chat;

use crate::protocol::Operation;
use serde_json::Value;

pub struct Bridge {
    pub operation: Operation,
    pub body: Value,
}

impl Bridge {
    pub fn request(operation: Operation, body: &Value) -> Option<Self> {
        let (operation, body) = match operation {
            Operation::Chat => (Operation::Responses, chat_to_responses::request(body).ok()?),
            Operation::Responses if body.get("store").and_then(Value::as_bool) == Some(false) => {
                (Operation::Chat, responses_to_chat::request(body).ok()?)
            }
            _ => return None,
        };
        Some(Self { operation, body })
    }

    pub fn reply(operation: Operation, body: &Value, alias: &str) -> Result<Value, ()> {
        match operation {
            Operation::Chat => chat_to_responses::reply(body, alias),
            Operation::Responses => responses_to_chat::reply(body, alias),
            _ => Err(()),
        }
    }
}
