//! Lossless subset shared by the public text and client-function protocols.
use serde_json::Value;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Request {
    pub messages: Vec<Message>,
    pub tools: Vec<Tool>,
    pub max_tokens: Option<u64>,
    pub temperature: Option<Value>,
    pub top_p: Option<Value>,
    pub stop: Vec<String>,
    pub choice: Option<Choice>,
    pub parallel: Option<bool>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Message {
    pub role: Role,
    pub parts: Vec<Part>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Role {
    System,
    Developer,
    User,
    Assistant,
    Tool,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Part {
    Text(String),
    Call {
        id: String,
        name: String,
        arguments: Value,
    },
    Result {
        id: String,
        content: Value,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Tool {
    pub name: String,
    pub description: Option<String>,
    pub parameters: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Choice {
    Auto,
    None,
    Required,
    Named(String),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Finish {
    Stop,
    Length,
    ToolCalls,
    Safety,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Reply {
    pub id: String,
    pub parts: Vec<Part>,
    pub finish: Finish,
    pub usage: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Event {
    Text(String),
    ToolStart {
        index: usize,
        id: String,
        name: String,
    },
    ToolArguments {
        index: usize,
        fragment: String,
    },
    Finish(Finish),
}

pub(super) fn object_arguments(value: &str) -> Result<Value, ()> {
    let parsed: Value = serde_json::from_str(value).map_err(|_| ())?;
    parsed.is_object().then_some(parsed).ok_or(())
}

pub(super) fn result_text(value: &Value) -> Result<String, ()> {
    match value {
        Value::String(text) => Ok(text.clone()),
        Value::Object(_) => serde_json::to_string(value).map_err(|_| ()),
        _ => Err(()),
    }
}
