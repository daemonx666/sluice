use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    ChatCompletions,
    Responses,
    Messages,
    Gemini,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Input {
    Text,
    Image,
    Audio,
    File,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    #[serde(default = "default_protocols")]
    pub protocols: BTreeSet<Protocol>,
    #[serde(default)]
    pub tools: bool,
    #[serde(default)]
    pub streaming: bool,
    #[serde(default = "default_inputs")]
    pub inputs: BTreeSet<Input>,
}

fn default_protocols() -> BTreeSet<Protocol> {
    [Protocol::ChatCompletions].into_iter().collect()
}

fn default_inputs() -> BTreeSet<Input> {
    [Input::Text].into_iter().collect()
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            protocols: default_protocols(),
            tools: false,
            streaming: false,
            inputs: default_inputs(),
        }
    }
}

impl Profile {
    pub fn validate(&self) -> Result<(), String> {
        if self.protocols.is_empty() || self.inputs.is_empty() {
            return Err("protocols and inputs must not be empty".into());
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct Requirements {
    protocol: Protocol,
    tools: bool,
    streaming: bool,
    inputs: BTreeSet<Input>,
    unknown_input: bool,
}

impl Requirements {
    pub fn chat(input: &Value, streaming: bool) -> Self {
        let mut result = Self {
            protocol: Protocol::ChatCompletions,
            tools: ["tools", "functions", "tool_choice", "function_call"]
                .iter()
                .any(|key| {
                    input.get(*key).is_some_and(|value| {
                        !value.is_null()
                            && value != "none"
                            && value.as_array().is_none_or(|items| !items.is_empty())
                    })
                }),
            streaming,
            inputs: BTreeSet::new(),
            unknown_input: false,
        };
        if let Some(messages) = input.get("messages").and_then(Value::as_array) {
            for message in messages {
                if !message.is_object() {
                    result.unknown_input = true;
                    continue;
                }
                if matches!(
                    message.get("role").and_then(Value::as_str),
                    Some("tool" | "function")
                ) || message.get("tool_calls").is_some_and(|v| !v.is_null())
                    || message.get("function_call").is_some_and(|v| !v.is_null())
                {
                    result.tools = true;
                }
                if message.get("audio").is_some_and(|audio| !audio.is_null()) {
                    result.inputs.insert(Input::Audio);
                }
                match message.get("content") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(_)) => {
                        result.inputs.insert(Input::Text);
                    }
                    Some(Value::Array(parts)) => {
                        for part in parts {
                            let kind = match part.get("type").and_then(Value::as_str) {
                                Some("text" | "refusal") => Some(Input::Text),
                                Some("image_url") => Some(Input::Image),
                                Some("input_audio") => Some(Input::Audio),
                                Some("file") => Some(Input::File),
                                _ => None,
                            };
                            if let Some(kind) = kind {
                                result.inputs.insert(kind);
                            } else {
                                result.unknown_input = true;
                            }
                        }
                    }
                    _ => result.unknown_input = true,
                }
            }
        } else {
            result.unknown_input = true;
        }
        result
    }

    pub fn mismatch(&self, profile: &Profile) -> Option<&'static str> {
        if !profile.protocols.contains(&self.protocol) {
            return Some("unsupported_protocol");
        }
        if self.tools && !profile.tools {
            return Some("unsupported_tools");
        }
        if self.streaming && !profile.streaming {
            return Some("unsupported_streaming");
        }
        if self.unknown_input || !self.inputs.is_subset(&profile.inputs) {
            return Some("unsupported_input");
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn defaults_and_requirements_are_conservative() {
        let profile: Profile = toml::from_str("").unwrap();
        assert!(profile.validate().is_ok());
        assert_eq!(
            Requirements::chat(
                &json!({"messages":[{"role":"user","content":"hello"}]}),
                false
            )
            .mismatch(&profile),
            None
        );
        assert_eq!(
            Requirements::chat(
                &json!({"messages":[{"role":"user","content":[{"type":"image_url"}]}]}),
                false
            )
            .mismatch(&profile),
            Some("unsupported_input")
        );
        assert_eq!(
            Requirements::chat(
                &json!({"messages":[{"role":"user","content":[{"type":"unknown"}]}]}),
                false
            )
            .mismatch(&profile),
            Some("unsupported_input")
        );
        assert_eq!(
            Requirements::chat(&json!({"messages":[{"role":"tool","content":"ok"}]}), false)
                .mismatch(&profile),
            Some("unsupported_tools")
        );
        assert_eq!(
            Requirements::chat(&json!({"messages":[]}), true).mismatch(&profile),
            Some("unsupported_streaming")
        );
    }
}
