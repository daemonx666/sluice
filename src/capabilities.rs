use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    ChatCompletions,
    Embeddings,
    Rerank,
    Moderations,
    SystemOne,
    Images,
    ImageEdits,
    AudioSpeech,
    AudioTranscriptions,
    AudioTranslations,
    VideoJobs,
    Realtime,
    Responses,
    #[serde(rename = "responses_websocket")]
    ResponsesWebSocket,
    Messages,
    Gemini,
    BedrockConverse,
    BedrockInvoke,
}

impl Protocol {
    pub fn name(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat_completions",
            Self::Embeddings => "embeddings",
            Self::Rerank => "rerank",
            Self::Moderations => "moderations",
            Self::SystemOne => "system_one",
            Self::Images => "images",
            Self::ImageEdits => "image_edits",
            Self::AudioSpeech => "audio_speech",
            Self::AudioTranscriptions => "audio_transcriptions",
            Self::AudioTranslations => "audio_translations",
            Self::VideoJobs => "video_jobs",
            Self::Realtime => "realtime",
            Self::Responses => "responses",
            Self::ResponsesWebSocket => "responses_websocket",
            Self::Messages => "messages",
            Self::Gemini => "gemini",
            Self::BedrockConverse => "bedrock_converse",
            Self::BedrockInvoke => "bedrock_invoke",
        }
    }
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub binary_audio: bool,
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
            binary_audio: false,
            inputs: default_inputs(),
        }
    }
}

impl Profile {
    pub fn validate(&self) -> Result<(), String> {
        if self.protocols.is_empty() || self.inputs.is_empty() {
            return Err("protocols and inputs must not be empty".into());
        }
        if self.binary_audio
            && !(self.streaming
                && self.protocols.contains(&Protocol::Realtime)
                && self.inputs.contains(&Input::Audio))
        {
            return Err("binary_audio requires a streaming realtime audio profile".into());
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
    pub fn streaming(&self) -> bool {
        self.streaming
    }
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    pub fn responses_websocket(body: &Value) -> Self {
        let mut requirements = Self::native(Protocol::Responses, body, true);
        requirements.protocol = Protocol::ResponsesWebSocket;
        requirements
    }

    pub fn native(protocol: Protocol, body: &Value, streaming: bool) -> Self {
        if protocol == Protocol::ChatCompletions {
            return Self::chat(body, streaming);
        }
        if protocol == Protocol::BedrockInvoke && body.get("anthropic_version").is_some() {
            let mut result = Self::native(Protocol::Messages, body, streaming);
            result.protocol = protocol;
            return result;
        }
        let mut result = Self {
            protocol,
            tools: false,
            streaming,
            inputs: BTreeSet::new(),
            unknown_input: false,
        };
        for key in ["tools", "tool_choice", "toolConfig", "tool_config"] {
            if body.get(key).is_some_and(|v| {
                !v.is_null() && v != "none" && v.as_array().is_none_or(|a| !a.is_empty())
            }) {
                result.tools = true;
            }
        }
        if let Some(tools) = body.get("tools").filter(|v| !v.is_null()) {
            match tools.as_array() {
                Some(tools) => {
                    for tool in tools {
                        let supported = match protocol {
                            Protocol::Responses | Protocol::ResponsesWebSocket => {
                                tool.get("type").and_then(Value::as_str) == Some("function")
                            }
                            Protocol::Messages => tool.is_object() && tool.get("type").is_none(),
                            Protocol::Gemini => tool.as_object().is_some_and(|object| {
                                !object.is_empty()
                                    && object.keys().all(|key| {
                                        matches!(
                                            key.as_str(),
                                            "functionDeclarations" | "function_declarations"
                                        )
                                    })
                            }),
                            Protocol::ChatCompletions => true,
                            Protocol::BedrockInvoke => tool.is_object(),
                            Protocol::Embeddings
                            | Protocol::Rerank
                            | Protocol::Images
                            | Protocol::ImageEdits
                            | Protocol::AudioSpeech
                            | Protocol::AudioTranscriptions
                            | Protocol::AudioTranslations
                            | Protocol::VideoJobs
                            | Protocol::Realtime
                            | Protocol::Moderations
                            | Protocol::SystemOne
                            | Protocol::BedrockConverse => false,
                        };
                        if !supported {
                            result.unknown_input = true;
                        }
                    }
                }
                None => result.unknown_input = true,
            }
        }
        match protocol {
            Protocol::Embeddings
            | Protocol::Rerank
            | Protocol::Images
            | Protocol::AudioSpeech
            | Protocol::SystemOne => {
                result.inputs.insert(Input::Text);
            }
            Protocol::ImageEdits => {
                result.inputs.insert(Input::Image);
                result.inputs.insert(Input::Text);
            }
            Protocol::AudioTranscriptions | Protocol::AudioTranslations => {
                result.inputs.insert(Input::Audio);
                if body
                    .get("prompt")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                {
                    result.inputs.insert(Input::Text);
                }
            }
            Protocol::BedrockConverse => result.bedrock_request(body),
            Protocol::BedrockInvoke => {
                result.inputs.insert(Input::Text);
                if ["inputImage", "image", "images"].iter().any(|key| {
                    body.get(key)
                        .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()))
                }) || [
                    "/imageVariationParams/images",
                    "/inPaintingParams/image",
                    "/outPaintingParams/image",
                ]
                .iter()
                .any(|path| body.pointer(path).is_some_and(|v| !v.is_null()))
                {
                    result.inputs.insert(Input::Image);
                }
            }
            Protocol::Moderations => match crate::protocol::Operation::moderation_inputs(body) {
                Some((text, image)) => {
                    if text {
                        result.inputs.insert(Input::Text);
                    }
                    if image {
                        result.inputs.insert(Input::Image);
                    }
                }
                None => result.unknown_input = true,
            },
            Protocol::Realtime => {}
            Protocol::VideoJobs => {
                if let Some(content) = body.get("content") {
                    match content.as_array() {
                        Some(items) => {
                            for item in items {
                                match item.get("type").and_then(Value::as_str) {
                                    Some("text") => {
                                        result.inputs.insert(Input::Text);
                                    }
                                    Some("image_url") => {
                                        result.inputs.insert(Input::Image);
                                    }
                                    Some("audio_url") => {
                                        result.inputs.insert(Input::Audio);
                                    }
                                    Some("video_url") => {
                                        result.inputs.insert(Input::File);
                                    }
                                    _ => result.unknown_input = true,
                                }
                            }
                        }
                        None => result.unknown_input = true,
                    }
                }
            }
            Protocol::Responses | Protocol::ResponsesWebSocket => {
                if let Some(instructions) = body.get("instructions") {
                    result.text_value(instructions);
                }
                match body.get("input") {
                    Some(Value::String(_)) => {
                        result.inputs.insert(Input::Text);
                    }
                    Some(Value::Array(items)) => {
                        for item in items {
                            result.responses_item(item);
                        }
                    }
                    _ => result.unknown_input = true,
                }
            }
            Protocol::Messages => {
                if let Some(system) = body.get("system") {
                    result.anthropic_content(system);
                }
                match body.get("messages").and_then(Value::as_array) {
                    Some(messages) => {
                        for message in messages {
                            match message.get("content") {
                                Some(content) => result.anthropic_content(content),
                                None => result.unknown_input = true,
                            }
                        }
                    }
                    None => result.unknown_input = true,
                }
            }
            Protocol::Gemini => {
                if let Some(system) = body
                    .get("systemInstruction")
                    .or_else(|| body.get("system_instruction"))
                {
                    result.gemini_content(system);
                }
                match body.get("contents").and_then(Value::as_array) {
                    Some(contents) => {
                        for content in contents {
                            result.gemini_content(content);
                        }
                    }
                    None => result.unknown_input = true,
                }
            }
            Protocol::ChatCompletions => unreachable!(),
        }
        result
    }

    fn bedrock_request(&mut self, body: &Value) {
        if body.get("toolConfig").is_some_and(|v| !v.is_null()) {
            self.tools = true;
        }
        if let Some(system) = body.get("system") {
            match system.as_array() {
                Some(blocks) => {
                    for block in blocks {
                        self.bedrock_block(block);
                    }
                }
                None => self.unknown_input = true,
            }
        }
        if let Some(messages) = body.get("messages") {
            match messages.as_array() {
                Some(messages) => {
                    for message in messages {
                        match message.get("content").and_then(Value::as_array) {
                            Some(blocks) => {
                                for block in blocks {
                                    self.bedrock_block(block);
                                }
                            }
                            None => self.unknown_input = true,
                        }
                    }
                }
                None => self.unknown_input = true,
            }
        }
    }

    fn bedrock_block(&mut self, block: &Value) {
        let Some(object) = block.as_object().filter(|o| o.len() == 1) else {
            self.unknown_input = true;
            return;
        };
        let Some((key, value)) = object.iter().next() else {
            self.unknown_input = true;
            return;
        };
        let inline_media =
            |media: &Value| media.is_object() && media.pointer("/source/s3Location").is_none();
        match key.as_str() {
            "text" if value.is_string() => {
                self.inputs.insert(Input::Text);
            }
            "json" if !value.is_null() => {
                self.inputs.insert(Input::Text);
            }
            "image" if inline_media(value) => {
                self.inputs.insert(Input::Image);
            }
            "audio" if inline_media(value) => {
                self.inputs.insert(Input::Audio);
            }
            "document" | "video" if inline_media(value) => {
                self.inputs.insert(Input::File);
            }
            "cachePoint" if value.is_object() => {}
            "reasoningContent" if value.is_object() => {
                self.inputs.insert(Input::Text);
            }
            "toolUse" | "toolAddition" | "toolRemoval" if value.is_object() => {
                self.tools = true;
            }
            "guardContent" if value.is_object() => {
                let Some(guard) = value.as_object().filter(|o| o.len() == 1) else {
                    self.unknown_input = true;
                    return;
                };
                if guard
                    .get("text")
                    .and_then(|v| v.get("text"))
                    .is_some_and(Value::is_string)
                {
                    self.inputs.insert(Input::Text);
                } else if guard.get("image").is_some_and(inline_media) {
                    self.inputs.insert(Input::Image);
                } else {
                    self.unknown_input = true;
                }
            }
            "toolResult" if value.is_object() => {
                self.tools = true;
                match value.get("content").and_then(Value::as_array) {
                    Some(blocks) => {
                        for block in blocks {
                            self.bedrock_block(block);
                        }
                    }
                    None => self.unknown_input = true,
                }
            }
            _ => self.unknown_input = true,
        }
    }

    fn text_value(&mut self, value: &Value) {
        if value.is_string() {
            self.inputs.insert(Input::Text);
        } else {
            self.unknown_input = true;
        }
    }

    fn responses_item(&mut self, item: &Value) {
        match item.get("type").and_then(Value::as_str) {
            Some("input_text" | "output_text" | "text" | "refusal") => {
                self.inputs.insert(Input::Text);
            }
            Some("input_image") => {
                self.inputs.insert(Input::Image);
            }
            Some("input_file") => {
                self.inputs.insert(Input::File);
            }
            Some("function_call" | "function_call_output" | "mcp_approval_response") => {
                self.tools = true;
                if let Some(output) = item.get("output") {
                    match output {
                        Value::String(_) => {
                            self.inputs.insert(Input::Text);
                        }
                        Value::Array(items) => {
                            for item in items {
                                self.responses_item(item);
                            }
                        }
                        _ => self.unknown_input = true,
                    }
                }
            }
            Some("message") | None if item.is_object() && item.get("content").is_some() => {
                match &item["content"] {
                    Value::String(_) => {
                        self.inputs.insert(Input::Text);
                    }
                    Value::Array(items) => {
                        for item in items {
                            self.responses_item(item);
                        }
                    }
                    _ => self.unknown_input = true,
                }
            }
            // Reasoning and item references can be returned by Responses and supplied as context.
            Some("reasoning" | "item_reference") => {}
            _ => self.unknown_input = true,
        }
    }

    fn anthropic_content(&mut self, content: &Value) {
        match content {
            Value::String(_) => {
                self.inputs.insert(Input::Text);
            }
            Value::Array(items) => {
                for item in items {
                    match item.get("type").and_then(Value::as_str) {
                        Some("text" | "thinking" | "redacted_thinking") => {
                            self.inputs.insert(Input::Text);
                        }
                        Some("image") => {
                            self.inputs.insert(Input::Image);
                        }
                        Some("document") => {
                            self.inputs.insert(Input::File);
                        }
                        Some("tool_use") => self.tools = true,
                        Some("tool_result") => {
                            self.tools = true;
                            if let Some(nested) = item.get("content") {
                                self.anthropic_content(nested);
                            }
                        }
                        _ => self.unknown_input = true,
                    }
                }
            }
            _ => self.unknown_input = true,
        }
    }

    fn gemini_content(&mut self, content: &Value) {
        match content.get("parts").and_then(Value::as_array) {
            Some(parts) => {
                for part in parts {
                    let Some(object) = part.as_object() else {
                        self.unknown_input = true;
                        continue;
                    };
                    let mut recognized = false;
                    for (key, value) in object {
                        match key.as_str() {
                            "text" => {
                                self.text_value(value);
                                recognized = true;
                            }
                            "inlineData" | "inline_data" | "fileData" | "file_data" => {
                                recognized = true;
                                let mime = value
                                    .get("mimeType")
                                    .or_else(|| value.get("mime_type"))
                                    .and_then(Value::as_str);
                                match mime {
                                    Some(mime) if mime.starts_with("image/") => {
                                        self.inputs.insert(Input::Image);
                                    }
                                    Some(mime) if mime.starts_with("audio/") => {
                                        self.inputs.insert(Input::Audio);
                                    }
                                    Some(mime) if !mime.is_empty() => {
                                        self.inputs.insert(Input::File);
                                    }
                                    _ => self.unknown_input = true,
                                }
                            }
                            "functionCall" | "function_call" | "functionResponse"
                            | "function_response" => {
                                self.tools = true;
                                recognized = true;
                            }
                            "thought" | "thoughtSignature" | "thought_signature"
                            | "videoMetadata" | "video_metadata" => {}
                            _ => self.unknown_input = true,
                        }
                    }
                    if !recognized {
                        self.unknown_input = true;
                    }
                }
            }
            None => self.unknown_input = true,
        }
    }

    pub fn mismatch_optional(&self, profile: Option<&Profile>) -> Option<&'static str> {
        match profile {
            Some(profile) => self.mismatch(profile),
            None if self.protocol == Protocol::ChatCompletions => None,
            None => Some("unsupported_protocol"),
        }
    }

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

    fn full_profile(protocol: Protocol) -> Profile {
        Profile {
            protocols: [protocol].into_iter().collect(),
            tools: true,
            streaming: true,
            binary_audio: false,
            inputs: [Input::Text, Input::Image, Input::Audio, Input::File]
                .into_iter()
                .collect(),
        }
    }

    #[test]
    fn binary_audio_requires_realtime_audio_and_streaming_capabilities() {
        let mut profile = full_profile(Protocol::Realtime);
        profile.binary_audio = true;
        assert!(profile.validate().is_ok());
        profile.streaming = false;
        assert!(profile.validate().is_err());
        profile.streaming = true;
        profile.inputs.remove(&Input::Audio);
        assert!(profile.validate().is_err());
        profile.inputs.insert(Input::Audio);
        profile.protocols = [Protocol::Responses].into_iter().collect();
        assert!(profile.validate().is_err());
    }

    #[test]
    fn native_requires_explicit_profile_and_chat_remains_compatible() {
        let chat = Requirements::native(Protocol::ChatCompletions, &json!({"messages":[]}), false);
        assert_eq!(chat.mismatch_optional(None), None);
        let native = Requirements::native(Protocol::Responses, &json!({"input":"hello"}), false);
        assert_eq!(native.mismatch_optional(None), Some("unsupported_protocol"));
        assert_eq!(
            native.mismatch_optional(Some(&full_profile(Protocol::Responses))),
            None
        );
    }

    #[test]
    fn responses_recognizes_context_and_modalities() {
        let body = json!({"instructions":"help", "input":[
            {"role":"user","content":[{"type":"input_text","text":"hi"},{"type":"input_image","image_url":"url"},{"type":"input_file","file_id":"id"}]},
            {"type":"function_call","name":"f","arguments":"{}","call_id":"1"},
            {"type":"function_call_output","call_id":"1","output":"done"},
            {"type":"reasoning","id":"r","summary":[]}, {"type":"item_reference","id":"i"}
        ],"tools":[{"type":"function","name":"f"}]});
        let req = Requirements::native(Protocol::Responses, &body, true);
        assert_eq!(req.mismatch(&full_profile(Protocol::Responses)), None);
        let mut profile = full_profile(Protocol::Responses);
        profile.inputs.remove(&Input::Image);
        assert_eq!(req.mismatch(&profile), Some("unsupported_input"));
        profile.tools = false;
        assert_eq!(req.mismatch(&profile), Some("unsupported_tools"));
        let unknown = Requirements::native(
            Protocol::Responses,
            &json!({"input":[{"type":"future"}]}),
            false,
        );
        assert_eq!(
            unknown.mismatch(&full_profile(Protocol::Responses)),
            Some("unsupported_input")
        );
    }

    #[test]
    fn anthropic_nested_tool_results_are_inspected() {
        let body = json!({"system":[{"type":"text","text":"system"}],"tools":[{"name":"f","input_schema":{}}],"messages":[
            {"role":"assistant","content":[{"type":"tool_use","name":"f","id":"1","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"1","content":[{"type":"image","source":{}},{"type":"document","source":{}}]}]}
        ]});
        let req = Requirements::native(Protocol::Messages, &body, false);
        assert_eq!(req.mismatch(&full_profile(Protocol::Messages)), None);
        let mut profile = full_profile(Protocol::Messages);
        profile.inputs.remove(&Input::File);
        assert_eq!(req.mismatch(&profile), Some("unsupported_input"));
        let unknown = Requirements::native(
            Protocol::Messages,
            &json!({"messages":[{"content":[{"type":"tool_result","content":[{"type":"future"}]}]}]}),
            false,
        );
        assert_eq!(
            unknown.mismatch(&full_profile(Protocol::Messages)),
            Some("unsupported_input")
        );
    }

    #[test]
    fn gemini_classifies_mime_and_function_parts() {
        let body = json!({"systemInstruction":{"parts":[{"text":"system"}]}, "tools":[{"functionDeclarations":[]}],"contents":[{"parts":[
            {"text":"hello"},{"inlineData":{"mimeType":"image/png","data":"x"}},
            {"fileData":{"mimeType":"audio/wav","fileUri":"x"}},{"fileData":{"mimeType":"application/pdf","fileUri":"x"}},
            {"functionCall":{"name":"f","args":{}}},{"functionResponse":{"name":"f","response":{}}}
        ]}]});
        let req = Requirements::native(Protocol::Gemini, &body, false);
        assert_eq!(req.mismatch(&full_profile(Protocol::Gemini)), None);
        let mut profile = full_profile(Protocol::Gemini);
        profile.inputs.remove(&Input::Audio);
        assert_eq!(req.mismatch(&profile), Some("unsupported_input"));
        let unknown = Requirements::native(
            Protocol::Gemini,
            &json!({"contents":[{"parts":[{"inlineData":{"data":"x"}}]}]}),
            false,
        );
        assert_eq!(
            unknown.mismatch(&full_profile(Protocol::Gemini)),
            Some("unsupported_input")
        );
    }
    #[test]
    fn realtime_requires_protocol_and_streaming_only() {
        let req = Requirements::native(Protocol::Realtime, &json!({}), true);
        let mut profile = full_profile(Protocol::Realtime);
        assert_eq!(req.mismatch(&profile), None);
        profile.streaming = false;
        assert_eq!(req.mismatch(&profile), Some("unsupported_streaming"));
        assert_eq!(req.mismatch_optional(None), Some("unsupported_protocol"));
    }
    #[test]
    fn responses_websocket_requires_separate_profile_and_streaming() {
        let body = json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":"https://example.test"}]}],"tools":[{"type":"function","name":"f"}]});
        let req = Requirements::responses_websocket(&body);
        let http_profile = full_profile(Protocol::Responses);
        let mut ws_profile = full_profile(Protocol::ResponsesWebSocket);
        assert_eq!(req.mismatch(&http_profile), Some("unsupported_protocol"));
        assert_eq!(req.mismatch(&ws_profile), None);
        ws_profile.streaming = false;
        assert_eq!(req.mismatch(&ws_profile), Some("unsupported_streaming"));
        ws_profile.streaming = true;
        ws_profile.inputs.remove(&Input::Image);
        assert_eq!(req.mismatch(&ws_profile), Some("unsupported_input"));
        let direct = Requirements::native(Protocol::ResponsesWebSocket, &body, true);
        assert_eq!(
            direct.mismatch(&full_profile(Protocol::ResponsesWebSocket)),
            None
        );
        assert_eq!(
            serde_json::to_string(&Protocol::ResponsesWebSocket).unwrap(),
            "\"responses_websocket\""
        );
    }
    #[test]
    fn moderation_requires_each_present_input_modality() {
        let body = json!({"input":[{"type":"text","text":"a"},{"type":"image_url","image_url":{"url":"https://example.test/image"}}]});
        let req = Requirements::native(Protocol::Moderations, &body, false);
        let mut profile = full_profile(Protocol::Moderations);
        assert_eq!(req.mismatch(&profile), None);
        profile.inputs.remove(&Input::Image);
        assert_eq!(req.mismatch(&profile), Some("unsupported_input"));
    }
    #[test]
    fn bedrock_classifies_content_and_tools() {
        let body = json!({"messages":[{"role":"user","content":[{"text":"hi"},{"image":{"format":"png","source":{"bytes":"AA=="}}},{"toolResult":{"toolUseId":"x","content":[{"text":"ok"}]}}]}]});
        let req = Requirements::native(Protocol::BedrockConverse, &body, true);
        let mut profile = full_profile(Protocol::BedrockConverse);
        assert_eq!(req.mismatch(&profile), None);
        profile.inputs.remove(&Input::Image);
        assert_eq!(req.mismatch(&profile), Some("unsupported_input"));
        profile.inputs.insert(Input::Image);
        profile.tools = false;
        assert_eq!(req.mismatch(&profile), Some("unsupported_tools"));
        let count = json!({"messages":[{"role":"user","content":[{"audio":{}}]}]});
        let req = Requirements::native(Protocol::BedrockConverse, &count, false);
        let mut profile = full_profile(Protocol::BedrockConverse);
        profile.inputs.remove(&Input::Audio);
        assert_eq!(req.mismatch(&profile), Some("unsupported_input"));
    }
}
