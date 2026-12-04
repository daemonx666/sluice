use crate::capabilities::Protocol;
use serde_json::{Map, Value};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Operation {
    Chat,
    Embeddings,
    Rerank,
    Moderations,
    SystemOne,
    ImageGenerate,
    ImageEdit,
    Speech,
    Transcribe,
    TranslateAudio,
    JobCreate,
    JobGet,
    JobDelete,
    JobArtifact,
    JobContent,
    JobRetain,
    Realtime,
    Responses,
    ResponsesCount,
    ResponsesGet,
    ResponsesDelete,
    Messages,
    MessagesCount,
    GeminiGenerate,
    GeminiStream,
    GeminiCount,
    BedrockConverse,
    BedrockConverseStream,
    BedrockCountTokens,
    BedrockInvoke,
    BedrockInvokeStream,
    GeminiCacheCreate,
    GeminiCacheGet,
    GeminiCacheUpdate,
    GeminiCacheDelete,
}

impl Operation {
    pub fn is_billable(self) -> bool {
        matches!(
            self,
            Self::Chat
                | Self::Embeddings
                | Self::Rerank
                | Self::SystemOne
                | Self::ImageGenerate
                | Self::ImageEdit
                | Self::Speech
                | Self::Transcribe
                | Self::TranslateAudio
                | Self::JobCreate
                | Self::Realtime
                | Self::Responses
                | Self::Messages
                | Self::GeminiGenerate
                | Self::GeminiStream
                | Self::BedrockConverse
                | Self::BedrockConverseStream
                | Self::BedrockInvoke
                | Self::BedrockInvokeStream
                | Self::GeminiCacheCreate
                | Self::GeminiCacheUpdate
        )
    }

    pub fn is_cache(self) -> bool {
        matches!(
            self,
            Self::GeminiCacheCreate
                | Self::GeminiCacheGet
                | Self::GeminiCacheUpdate
                | Self::GeminiCacheDelete
        )
    }

    pub fn is_cache_resource(self) -> bool {
        matches!(
            self,
            Self::GeminiCacheGet | Self::GeminiCacheUpdate | Self::GeminiCacheDelete
        )
    }

    pub fn valid_cache_name(name: &str) -> bool {
        name.strip_prefix("cachedContents/")
            .is_some_and(Self::valid_job_id)
    }

    pub fn is_job(self) -> bool {
        matches!(
            self,
            Self::JobCreate
                | Self::JobGet
                | Self::JobDelete
                | Self::JobArtifact
                | Self::JobContent
                | Self::JobRetain
        )
    }

    pub fn is_job_resource(self) -> bool {
        matches!(
            self,
            Self::JobGet | Self::JobDelete | Self::JobArtifact | Self::JobContent | Self::JobRetain
        )
    }

    pub fn valid_job_id(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 256
            && value.trim() == value
            && !value.contains("..")
            && value != "."
            && !value
                .chars()
                .any(|c| c.is_control() || c == '/' || c == '\\')
    }

    pub fn is_upload(self) -> bool {
        matches!(
            self,
            Self::ImageEdit | Self::Transcribe | Self::TranslateAudio
        )
    }

    pub fn is_audio_upload(self) -> bool {
        matches!(self, Self::Transcribe | Self::TranslateAudio)
    }

    pub fn protocol(self) -> Protocol {
        match self {
            Self::Chat => Protocol::ChatCompletions,
            Self::BedrockInvoke | Self::BedrockInvokeStream => Protocol::BedrockInvoke,
            Self::Realtime => Protocol::Realtime,
            Self::BedrockConverse | Self::BedrockConverseStream | Self::BedrockCountTokens => {
                Protocol::BedrockConverse
            }
            Self::Embeddings => Protocol::Embeddings,
            Self::Rerank => Protocol::Rerank,
            Self::Moderations => Protocol::Moderations,
            Self::SystemOne => Protocol::SystemOne,
            Self::ImageGenerate => Protocol::Images,
            Self::ImageEdit => Protocol::ImageEdits,
            Self::Speech => Protocol::AudioSpeech,
            Self::Transcribe => Protocol::AudioTranscriptions,
            Self::TranslateAudio => Protocol::AudioTranslations,
            Self::JobCreate
            | Self::JobGet
            | Self::JobDelete
            | Self::JobArtifact
            | Self::JobContent
            | Self::JobRetain => Protocol::VideoJobs,
            Self::Responses | Self::ResponsesCount | Self::ResponsesGet | Self::ResponsesDelete => {
                Protocol::Responses
            }
            Self::Messages | Self::MessagesCount => Protocol::Messages,
            Self::GeminiGenerate
            | Self::GeminiStream
            | Self::GeminiCount
            | Self::GeminiCacheCreate
            | Self::GeminiCacheGet
            | Self::GeminiCacheUpdate
            | Self::GeminiCacheDelete => Protocol::Gemini,
        }
    }

    pub fn path(self, base: &str, model: &str) -> Option<reqwest::Url> {
        let mut url = reqwest::Url::parse(base).ok()?;
        {
            let mut segments = url.path_segments_mut().map_err(|_| ()).ok()?;
            segments.pop_if_empty();
            match self {
                Self::Chat => {
                    segments.extend(["chat", "completions"]);
                }
                Self::BedrockConverse
                | Self::BedrockConverseStream
                | Self::BedrockCountTokens
                | Self::BedrockInvoke
                | Self::BedrockInvokeStream => {
                    if model.is_empty()
                        || model.trim() != model
                        || matches!(model, "." | "..")
                        || model.chars().any(char::is_control)
                    {
                        return None;
                    }
                    let action = match self {
                        Self::BedrockConverse => "converse",
                        Self::BedrockConverseStream => "converse-stream",
                        Self::BedrockCountTokens => "count-tokens",
                        Self::BedrockInvoke => "invoke",
                        Self::BedrockInvokeStream => "invoke-with-response-stream",
                        _ => unreachable!(),
                    };
                    segments.extend(["model", model, action]);
                }
                Self::Realtime => {
                    if model.is_empty()
                        || model.trim() != model
                        || model.chars().any(char::is_control)
                    {
                        return None;
                    }
                    segments.push("realtime");
                }
                Self::Embeddings => {
                    segments.push("embeddings");
                }
                Self::Rerank => {
                    segments.push("rerank");
                }
                Self::Moderations => {
                    segments.push("moderations");
                }
                Self::SystemOne => {
                    segments.push("systemone");
                }
                Self::ImageGenerate => {
                    segments.extend(["images", "generations"]);
                }
                Self::ImageEdit => {
                    segments.extend(["images", "edits"]);
                }
                Self::Speech => {
                    segments.extend(["audio", "speech"]);
                }
                Self::Transcribe => {
                    segments.extend(["audio", "transcriptions"]);
                }
                Self::TranslateAudio => {
                    segments.extend(["audio", "translations"]);
                }
                Self::JobCreate => {
                    segments.extend(["contents", "generations", "tasks"]);
                }
                Self::JobGet
                | Self::JobDelete
                | Self::JobArtifact
                | Self::JobContent
                | Self::JobRetain => {
                    if !Self::valid_job_id(model) {
                        return None;
                    }
                    segments.extend(["contents", "generations", "tasks", model]);
                }
                Self::Responses => {
                    segments.push("responses");
                }
                Self::ResponsesGet | Self::ResponsesDelete => {
                    if model.is_empty() || matches!(model, "." | "..") {
                        return None;
                    }
                    segments.extend(["responses", model]);
                }
                Self::ResponsesCount => {
                    segments.extend(["responses", "input_tokens"]);
                }
                Self::Messages => {
                    segments.push("messages");
                }
                Self::MessagesCount => {
                    segments.extend(["messages", "count_tokens"]);
                }
                Self::GeminiCacheCreate => {
                    segments.push("cachedContents");
                }
                Self::GeminiCacheGet | Self::GeminiCacheUpdate | Self::GeminiCacheDelete => {
                    if !Self::valid_job_id(model) {
                        return None;
                    }
                    segments.extend(["cachedContents", model]);
                }
                Self::GeminiGenerate | Self::GeminiStream | Self::GeminiCount => {
                    if model.is_empty()
                        || matches!(model, "." | "..")
                        || model.chars().any(char::is_control)
                    {
                        return None;
                    }
                    let method = match self {
                        Self::GeminiGenerate => "generateContent",
                        Self::GeminiStream => "streamGenerateContent",
                        Self::GeminiCount => "countTokens",
                        _ => unreachable!(),
                    };
                    segments.push("models");
                    segments.push(&format!("{model}:{method}"));
                }
            }
        }
        if self == Self::Realtime {
            url.query_pairs_mut().append_pair("model", model);
        }
        if self == Self::GeminiStream {
            url.query_pairs_mut().append_pair("alt", "sse");
        }
        Some(url)
    }

    pub fn parse_model_action(segment: &str) -> Option<(&str, Self)> {
        let (model, action) = segment.rsplit_once(':')?;
        if model.is_empty() || matches!(model, "." | "..") || model.chars().any(char::is_control) {
            return None;
        }
        let operation = match action {
            "generateContent" => Self::GeminiGenerate,
            "streamGenerateContent" => Self::GeminiStream,
            "countTokens" => Self::GeminiCount,
            _ => return None,
        };
        Some((model, operation))
    }

    pub fn streaming(self, input: &Value) -> Option<bool> {
        match self {
            Self::Embeddings
            | Self::Rerank
            | Self::Moderations
            | Self::ImageGenerate
            | Self::ImageEdit
            | Self::Speech
            | Self::Transcribe
            | Self::TranslateAudio
            | Self::JobCreate
            | Self::JobGet
            | Self::JobDelete
            | Self::JobArtifact
            | Self::JobContent
            | Self::JobRetain
            | Self::GeminiCacheCreate
            | Self::GeminiCacheGet
            | Self::GeminiCacheUpdate
            | Self::SystemOne
            | Self::GeminiCacheDelete => match input.get("stream") {
                None | Some(Value::Null) | Some(Value::Bool(false)) => Some(false),
                _ => None,
            },
            Self::GeminiStream
            | Self::Realtime
            | Self::BedrockConverseStream
            | Self::BedrockInvokeStream => Some(true),
            Self::BedrockConverse | Self::BedrockCountTokens | Self::BedrockInvoke => Some(false),
            Self::GeminiGenerate
            | Self::GeminiCount
            | Self::ResponsesCount
            | Self::MessagesCount => Some(false),
            _ => match input.get("stream") {
                None | Some(Value::Null) => Some(false),
                Some(Value::Bool(value)) => Some(*value),
                _ => None,
            },
        }
    }

    fn valid_job_content(body: &Value) -> bool {
        fn forbidden(value: &Value) -> bool {
            match value {
                Value::Object(map) => map.iter().any(|(key, value)| {
                    let k = key.to_ascii_lowercase();
                    k == "callback_url"
                        || k == "draft_task"
                        || k == "draft_task_id"
                        || k == "task_id"
                        || k.ends_with("_task_id")
                        || forbidden(value)
                }),
                Value::Array(items) => items.iter().any(forbidden),
                _ => false,
            }
        }
        fn media_url(value: &str, kind: &str) -> bool {
            if let Some(rest) = value.strip_prefix("data:") {
                let Some((metadata, data)) = rest.split_once(',') else {
                    return false;
                };
                let Some(mime) = metadata.strip_suffix(";base64") else {
                    return false;
                };
                let Some(subtype) = mime.strip_prefix(kind).and_then(|v| v.strip_prefix('/'))
                else {
                    return false;
                };
                if subtype.is_empty()
                    || !subtype
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
                    || data.is_empty()
                    || data.len() % 4 != 0
                {
                    return false;
                }
                let unpadded = data.trim_end_matches('=');
                return !unpadded.is_empty()
                    && data.len() - unpadded.len() <= 2
                    && unpadded
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'));
            }
            reqwest::Url::parse(value).ok().is_some_and(|url| {
                url.scheme() == "https"
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
            })
        }
        if forbidden(body) {
            return false;
        }
        body.get("content")
            .and_then(Value::as_array)
            .is_some_and(|items| {
                !items.is_empty()
                    && items.iter().all(|item| {
                        let Some(object) = item.as_object() else {
                            return false;
                        };
                        let Some(kind) = item.get("type").and_then(Value::as_str) else {
                            return false;
                        };
                        if !object
                            .keys()
                            .all(|key| key == "type" || key == "role" || key == kind)
                        {
                            return false;
                        }
                        if item.get("role").is_some_and(|v| !v.is_string()) {
                            return false;
                        }
                        match kind {
                            "text" => item
                                .get("text")
                                .and_then(Value::as_str)
                                .is_some_and(|s| !s.is_empty()),
                            "image_url" | "audio_url" | "video_url" => {
                                let Some(reference) = item.get(kind).and_then(Value::as_object)
                                else {
                                    return false;
                                };
                                if reference.len() != 1 {
                                    return false;
                                }
                                let media = match kind {
                                    "image_url" => "image",
                                    "audio_url" => "audio",
                                    _ => "video",
                                };
                                reference
                                    .get("url")
                                    .and_then(Value::as_str)
                                    .is_some_and(|url| media_url(url, media))
                            }
                            _ => false,
                        }
                    })
            })
    }

    pub(crate) fn moderation_inputs(body: &Value) -> Option<(bool, bool)> {
        fn image_url(value: &str) -> bool {
            if value.trim() != value || value.chars().any(char::is_control) {
                return false;
            }
            if let Some(rest) = value.strip_prefix("data:image/") {
                let Some((media, data)) = rest.split_once(";base64,") else {
                    return false;
                };
                if media.is_empty()
                    || !media
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.'))
                    || data.is_empty()
                    || data.len() % 4 != 0
                {
                    return false;
                }
                let raw = data.trim_end_matches('=');
                return !raw.is_empty()
                    && data.len() - raw.len() <= 2
                    && raw
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'/'));
            }
            reqwest::Url::parse(value).ok().is_some_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
            })
        }
        let input = body.get("input")?;
        if input.as_str().is_some_and(|s| !s.is_empty()) {
            return Some((true, false));
        }
        let items = input.as_array().filter(|v| !v.is_empty())?;
        if items
            .iter()
            .all(|v| v.as_str().is_some_and(|s| !s.is_empty()))
        {
            return Some((true, false));
        }
        let (mut text, mut image) = (false, false);
        for item in items {
            let obj = item.as_object()?;
            match obj.get("type").and_then(Value::as_str) {
                Some("text")
                    if obj.keys().all(|k| matches!(k.as_str(), "type" | "text"))
                        && obj
                            .get("text")
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.is_empty()) =>
                {
                    text = true
                }
                Some("image_url")
                    if obj
                        .keys()
                        .all(|k| matches!(k.as_str(), "type" | "image_url")) =>
                {
                    let reference = obj.get("image_url").and_then(Value::as_object)?;
                    if reference.len() != 1
                        || !reference
                            .get("url")
                            .and_then(Value::as_str)
                            .is_some_and(image_url)
                    {
                        return None;
                    }
                    image = true;
                }
                _ => return None,
            }
        }
        Some((text, image))
    }

    pub fn valid_request(self, body: &Value) -> bool {
        fn tokens(value: &Value) -> bool {
            value.as_array().is_some_and(|items| {
                !items.is_empty() && items.iter().all(|v| v.as_u64().is_some())
            })
        }
        fn text(value: &Value) -> bool {
            value.as_str().is_some_and(|s| !s.is_empty())
        }
        fn no_external_reference(value: &Value) -> bool {
            match value {
                Value::Object(object) => object.iter().all(|(key, value)| {
                    !matches!(
                        key.as_str(),
                        "fileData"
                            | "file_data"
                            | "fileUri"
                            | "file_uri"
                            | "fileId"
                            | "file_id"
                            | "cachedContent"
                            | "cached_content"
                            | "cachedContents"
                            | "cached_contents"
                    ) && no_external_reference(value)
                }),
                Value::Array(values) => values.iter().all(no_external_reference),
                _ => true,
            }
        }
        fn expiration(body: &Value, required: bool) -> bool {
            if body.get("expire_time").is_some() {
                return false;
            }
            let ttl = body.get("ttl");
            let expires = body.get("expireTime");
            if ttl.is_some() && expires.is_some() {
                return false;
            }
            let value = ttl.or(expires);
            if required && value.is_none() {
                return false;
            }
            value.is_none_or(|v| {
                v.as_str().is_some_and(|s| {
                    !s.is_empty() && s.trim() == s && !s.chars().any(char::is_control)
                })
            })
        }
        fn bedrock_invoke_inline(value: &Value) -> bool {
            match value {
                Value::Object(object) => object.iter().all(|(key, nested)| {
                    !matches!(
                        key.as_str(),
                        "s3Location" | "s3Uri" | "imageUrl" | "image_url"
                    ) && !(key == "source"
                        && matches!(
                            nested.get("type").and_then(Value::as_str),
                            Some("url" | "s3")
                        ))
                        && bedrock_invoke_inline(nested)
                }),
                Value::Array(items) => items.iter().all(bedrock_invoke_inline),
                _ => true,
            }
        }
        fn bedrock_conversation(value: &Value) -> bool {
            value.as_object().is_some_and(|obj| {
                obj.get("messages")
                    .and_then(Value::as_array)
                    .is_some_and(|v| !v.is_empty())
                    || obj
                        .get("system")
                        .and_then(Value::as_array)
                        .is_some_and(|v| !v.is_empty())
            })
        }
        match self {
            Self::BedrockConverse | Self::BedrockConverseStream => bedrock_conversation(body),
            Self::BedrockInvoke | Self::BedrockInvokeStream => {
                body.is_object() && no_external_reference(body) && bedrock_invoke_inline(body)
            }
            Self::BedrockCountTokens => {
                body.get("input")
                    .and_then(Value::as_object)
                    .is_some_and(|input| {
                        input.len() == 1 && input.get("converse").is_some_and(bedrock_conversation)
                    })
            }
            Self::Moderations => Self::moderation_inputs(body).is_some(),
            Self::SystemOne => crate::system_one::valid_request(body),
            Self::GeminiCacheCreate => body.as_object().is_some_and(|object| {
                !object.contains_key("name")
                    && expiration(body, false)
                    && no_external_reference(body)
                    && (body
                        .get("contents")
                        .and_then(Value::as_array)
                        .is_some_and(|a| !a.is_empty())
                        || body
                            .get("systemInstruction")
                            .or_else(|| body.get("system_instruction"))
                            .is_some_and(Value::is_object))
            }),
            Self::GeminiCacheUpdate => body.as_object().is_some_and(|object| {
                object
                    .keys()
                    .all(|key| matches!(key.as_str(), "ttl" | "expireTime"))
                    && expiration(body, true)
            }),
            Self::JobCreate => Self::valid_job_content(body),
            Self::Embeddings => match body.get("input") {
                Some(Value::String(s)) => !s.is_empty(),
                Some(Value::Array(values)) if !values.is_empty() => {
                    values.iter().all(text)
                        || values.iter().all(|v| v.as_u64().is_some())
                        || values.iter().all(tokens)
                }
                _ => false,
            },
            Self::ImageGenerate | Self::ImageEdit => {
                body.get("prompt").is_some_and(text)
                    && body
                        .get("partial_images")
                        .is_none_or(|v| v.is_null() || v.as_u64() == Some(0))
            }
            Self::Transcribe | Self::TranslateAudio => body
                .get("prompt")
                .is_none_or(|v| v.is_null() || v.is_string()),
            Self::Speech => {
                body.get("input").is_some_and(text)
                    && body.get("voice").is_some_and(text)
                    && body
                        .get("stream_format")
                        .is_none_or(|v| v.is_null() || v.as_str() == Some("audio"))
            }
            Self::Rerank => {
                body.get("query").is_some_and(text)
                    && body
                        .get("documents")
                        .and_then(Value::as_array)
                        .is_some_and(|values| !values.is_empty() && values.iter().all(text))
                    && body
                        .get("top_n")
                        .is_none_or(|v| v.is_null() || v.as_u64().is_some_and(|n| n > 0))
            }
            _ => true,
        }
    }

    pub fn rewrite_request(self, body: &mut Value, model: &str) {
        match self.protocol() {
            Protocol::BedrockInvoke => {}
            Protocol::BedrockConverse => {
                if let Some(object) = body.as_object_mut() {
                    object.remove("model");
                }
            }
            Protocol::SystemOne | Protocol::Moderations => {
                if let Some(object) = body.as_object_mut() {
                    object.remove("stream");
                    object.insert("model".into(), Value::String(model.to_owned()));
                }
            }
            Protocol::Gemini if self == Self::GeminiCacheCreate => {
                if let Some(object) = body.as_object_mut() {
                    object.insert("model".into(), Value::String(format!("models/{model}")));
                }
            }
            Protocol::Gemini if self == Self::GeminiCount => {
                for field in ["generateContentRequest", "generate_content_request"] {
                    if let Some(request) = body.get_mut(field).and_then(Value::as_object_mut) {
                        request.insert("model".into(), Value::String(format!("models/{model}")));
                    }
                }
            }
            Protocol::Gemini => {}
            _ => body["model"] = Value::String(model.to_owned()),
        }
    }

    pub fn valid_reply(self, value: &Value) -> bool {
        let Some(object) = value.as_object() else {
            return false;
        };
        let allowed_error = (matches!(self, Self::Responses | Self::ResponsesGet)
            && object.get("error") == Some(&Value::Null))
            || (self.is_job()
                && (object.get("error") == Some(&Value::Null)
                    || (matches!(
                        self,
                        Self::JobGet | Self::JobArtifact | Self::JobContent | Self::JobRetain
                    ) && object.get("status").and_then(Value::as_str) == Some("failed"))));
        if object.contains_key("error") && !allowed_error {
            return false;
        }
        match self {
            Self::Realtime | Self::BedrockConverseStream | Self::BedrockInvokeStream => false,
            Self::BedrockConverse => {
                object
                    .get("output")
                    .and_then(|o| o.get("message"))
                    .is_some_and(|message| {
                        message.get("role").and_then(Value::as_str) == Some("assistant")
                            && message.get("content").is_some_and(Value::is_array)
                    })
                    && object
                        .get("stopReason")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
            }
            Self::BedrockCountTokens => object.get("inputTokens").and_then(Value::as_u64).is_some(),
            Self::BedrockInvoke => true,
            Self::SystemOne => crate::system_one::valid_reply(value),
            Self::Moderations => {
                object
                    .get("results")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        !items.is_empty()
                            && items.iter().all(|item| {
                                item.is_object()
                                    && item.get("flagged").and_then(Value::as_bool).is_some()
                            })
                    })
            }
            Self::GeminiCacheCreate | Self::GeminiCacheGet | Self::GeminiCacheUpdate => object
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(Self::valid_cache_name),
            Self::GeminiCacheDelete => true,
            Self::Chat => object.get("choices").is_some_and(Value::is_array),
            Self::JobCreate => object
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(Self::valid_job_id),
            Self::JobGet | Self::JobArtifact | Self::JobContent | Self::JobRetain => {
                object
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(Self::valid_job_id)
                    && matches!(
                        object.get("status").and_then(Value::as_str),
                        Some(
                            "queued" | "running" | "succeeded" | "failed" | "cancelled" | "expired"
                        )
                    )
            }
            Self::JobDelete => true,
            Self::ImageGenerate | Self::ImageEdit => {
                object.get("created").and_then(Value::as_u64).is_some()
                    && object
                        .get("data")
                        .and_then(Value::as_array)
                        .is_some_and(|items| {
                            !items.is_empty()
                                && items.iter().all(|item| {
                                    item.is_object()
                                        && ["b64_json", "url"].iter().any(|key| {
                                            item.get(*key)
                                                .and_then(Value::as_str)
                                                .is_some_and(|s| !s.is_empty())
                                        })
                                })
                        })
            }
            Self::Speech => false,
            Self::Transcribe | Self::TranslateAudio => {
                object.get("text").is_some_and(Value::is_string)
            }
            Self::Embeddings => {
                object.get("object").and_then(Value::as_str) == Some("list")
                    && object
                        .get("data")
                        .and_then(Value::as_array)
                        .is_some_and(|items| {
                            !items.is_empty()
                                && items.iter().all(|item| {
                                    item.get("object").and_then(Value::as_str) == Some("embedding")
                                        && item.get("index").and_then(Value::as_u64).is_some()
                                        && item.get("embedding").is_some_and(|embedding| {
                                            match embedding {
                                                Value::String(s) => !s.is_empty(),
                                                Value::Array(values) => {
                                                    !values.is_empty()
                                                        && values.iter().all(|v| {
                                                            v.as_f64().is_some_and(f64::is_finite)
                                                        })
                                                }
                                                _ => false,
                                            }
                                        })
                                })
                        })
            }
            Self::Rerank => object
                .get("results")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items.iter().all(|item| {
                        item.get("index").and_then(Value::as_u64).is_some()
                            && item
                                .get("relevance_score")
                                .and_then(Value::as_f64)
                                .is_some_and(f64::is_finite)
                    })
                }),
            Self::Responses | Self::ResponsesGet => {
                object.get("output").is_some_and(Value::is_array)
            }
            Self::ResponsesDelete => object.get("deleted").and_then(Value::as_bool) == Some(true),
            Self::ResponsesCount => object.get("input_tokens").and_then(Value::as_u64).is_some(),
            Self::Messages => object.get("content").is_some_and(Value::is_array),
            Self::MessagesCount => object.get("input_tokens").and_then(Value::as_u64).is_some(),
            Self::GeminiGenerate | Self::GeminiStream => {
                object.get("candidates").is_some_and(Value::is_array)
                    || object.get("promptFeedback").is_some_and(Value::is_object)
            }
            Self::GeminiCount => object.get("totalTokens").and_then(Value::as_u64).is_some(),
        }
    }

    pub fn rewrite_reply(self, value: &mut Value, alias: &str) {
        if matches!(self, Self::BedrockInvoke | Self::BedrockInvokeStream) {
            return;
        }
        fn replace(object: &mut Map<String, Value>, key: &str, alias: &str) {
            if object.contains_key(key) {
                object.insert(key.into(), Value::String(alias.to_owned()));
            }
        }
        let Some(object) = value.as_object_mut() else {
            return;
        };
        match self {
            Self::GeminiCacheCreate | Self::GeminiCacheGet | Self::GeminiCacheUpdate => {
                if object.contains_key("model") {
                    object.insert("model".into(), Value::String(format!("models/{alias}")));
                }
            }
            Self::GeminiGenerate | Self::GeminiStream | Self::GeminiCount => {
                replace(object, "modelVersion", alias)
            }
            _ => {
                replace(object, "model", alias);
                for key in ["response", "message"] {
                    if let Some(nested) = object.get_mut(key).and_then(Value::as_object_mut) {
                        replace(nested, "model", alias);
                    }
                }
            }
        }
    }

    fn bedrock_invoke_usage(value: &Value) -> Option<Value> {
        let number = |name: &str| value.get(name).and_then(Value::as_u64);
        let (prompt, completion, read, written) = if value.get("type").and_then(Value::as_str)
            == Some("message")
        {
            let source = value.get("usage")?;
            let cache = |name: &str| match source.get(name) {
                Some(value) => value.as_u64().map(Some),
                None => Some(None),
            };
            let read = cache("cache_read_input_tokens")?;
            let written = cache("cache_creation_input_tokens")?;
            let prompt = source
                .get("input_tokens")?
                .as_u64()?
                .checked_add(read.unwrap_or(0))?
                .checked_add(written.unwrap_or(0))?;
            let completion = source.get("output_tokens")?.as_u64()?;
            (prompt, completion, read, written)
        } else if let Some(prompt) = number("inputTextTokenCount") {
            let completion = if let Some(results) = value.get("results").and_then(Value::as_array) {
                if results.is_empty() {
                    return None;
                }
                results.iter().try_fold(0u64, |total, result| {
                    total.checked_add(result.get("tokenCount")?.as_u64()?)
                })?
            } else if value.get("embedding").is_some_and(Value::is_array)
                || value.get("embeddingsByType").is_some_and(Value::is_object)
            {
                0
            } else {
                return None;
            };
            (prompt, completion, None, None)
        } else {
            (
                number("prompt_token_count")?,
                number("generation_token_count")?,
                None,
                None,
            )
        };
        let mut result = Map::from_iter([
            ("prompt_tokens".into(), prompt.into()),
            ("completion_tokens".into(), completion.into()),
            (
                "total_tokens".into(),
                prompt.checked_add(completion)?.into(),
            ),
            ("cached_input_tokens".into(), read.unwrap_or(0).into()),
        ]);
        if let Some(tokens) = written {
            result.insert("cache_write_input_tokens".into(), tokens.into());
        }
        Some(Value::Object(result))
    }

    pub(crate) fn bedrock_invoke_chunk_usage(value: &Value) -> Option<Value> {
        match value.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                let mut usage = Self::bedrock_invoke_usage(value.get("message")?)?;
                let fields = usage.as_object_mut()?;
                fields.remove("completion_tokens");
                fields.remove("total_tokens");
                return Some(usage);
            }
            Some("message_delta")
                if value
                    .pointer("/delta/stop_reason")
                    .is_some_and(Value::is_string) =>
            {
                let completion = value.pointer("/usage/output_tokens")?.as_u64()?;
                return Some(serde_json::json!({"completion_tokens": completion}));
            }
            _ => {}
        }
        if value.get("completionReason").is_some_and(Value::is_string) {
            let prompt = value.get("inputTextTokenCount")?.as_u64()?;
            let completion = value.get("totalOutputTextTokenCount")?.as_u64()?;
            return Some(serde_json::json!({
                "prompt_tokens": prompt,
                "completion_tokens": completion,
                "cached_input_tokens": 0,
            }));
        }
        if value.get("stop_reason").is_some_and(Value::is_string) {
            return Self::bedrock_invoke_usage(value);
        }
        None
    }

    pub fn usage(self, value: &Value) -> Option<Value> {
        if self == Self::BedrockInvoke {
            return Self::bedrock_invoke_usage(value);
        }
        if matches!(self, Self::BedrockConverse | Self::BedrockConverseStream) {
            let source = value
                .get("usage")
                .or_else(|| value.pointer("/metadata/usage"))?;
            let input = source.get("inputTokens").and_then(Value::as_u64);
            let read = match source.get("cacheReadInputTokens") {
                Some(v) => Some(v.as_u64()?),
                None => None,
            };
            let write = match source.get("cacheWriteInputTokens") {
                Some(v) => Some(v.as_u64()?),
                None => None,
            };
            let prompt = input
                .and_then(|n| n.checked_add(read.unwrap_or(0)))
                .and_then(|n| n.checked_add(write.unwrap_or(0)));
            let output = source.get("outputTokens").and_then(Value::as_u64);
            let mut usage = Map::new();
            if let Some(value) = prompt {
                usage.insert("prompt_tokens".into(), value.into());
            }
            if let Some(value) = output {
                usage.insert("completion_tokens".into(), value.into());
            }
            if let Some(value) = prompt.zip(output).and_then(|(a, b)| a.checked_add(b)) {
                usage.insert("total_tokens".into(), value.into());
            }
            if let Some(value) = read.or(prompt.map(|_| 0)) {
                usage.insert("cached_input_tokens".into(), value.into());
            }
            if let Some(value) = write {
                usage.insert("cache_write_input_tokens".into(), value.into());
            }
            return (!usage.is_empty()).then_some(Value::Object(usage));
        }
        let source = match self {
            Self::BedrockConverse
            | Self::BedrockConverseStream
            | Self::BedrockCountTokens
            | Self::BedrockInvoke
            | Self::BedrockInvokeStream => None,
            Self::Moderations => None,
            Self::SystemOne => value.get("usage"),
            Self::GeminiCacheCreate
            | Self::GeminiCacheGet
            | Self::GeminiCacheUpdate
            | Self::GeminiCacheDelete => None,
            Self::JobCreate
            | Self::JobGet
            | Self::JobDelete
            | Self::JobArtifact
            | Self::JobContent
            | Self::JobRetain
            | Self::Realtime => None,
            Self::Chat
            | Self::Embeddings
            | Self::ImageGenerate
            | Self::ImageEdit
            | Self::Transcribe
            | Self::TranslateAudio => value.get("usage"),
            Self::Speech => None,
            Self::Rerank => value.pointer("/meta/billed_units"),
            Self::Responses | Self::ResponsesCount | Self::ResponsesGet | Self::ResponsesDelete => {
                value
                    .get("usage")
                    .or_else(|| value.pointer("/response/usage"))
            }
            Self::Messages => match value.get("type").and_then(Value::as_str) {
                Some("message_start") => value.pointer("/message/usage"),
                Some("message_delta" | "message") | None => value.get("usage"),
                _ => None,
            },
            Self::MessagesCount => value.get("usage"),
            Self::GeminiGenerate | Self::GeminiStream | Self::GeminiCount => {
                value.get("usageMetadata")
            }
        }?;
        let number = |key: &str| source.get(key).and_then(Value::as_u64);
        let (prompt, completion, total) = match self {
            Self::BedrockConverse
            | Self::BedrockConverseStream
            | Self::BedrockCountTokens
            | Self::BedrockInvoke
            | Self::BedrockInvokeStream => {
                return None;
            }
            Self::Moderations => return None,
            Self::SystemOne => (number("input_tokens"), number("output_tokens"), None),
            Self::GeminiCacheCreate
            | Self::GeminiCacheGet
            | Self::GeminiCacheUpdate
            | Self::GeminiCacheDelete => return None,
            Self::JobCreate
            | Self::JobGet
            | Self::JobDelete
            | Self::JobArtifact
            | Self::JobContent
            | Self::JobRetain
            | Self::Realtime => return None,
            Self::Speech => return None,
            Self::ImageGenerate | Self::ImageEdit | Self::Transcribe | Self::TranslateAudio => (
                number("input_tokens"),
                number("output_tokens"),
                number("total_tokens"),
            ),
            Self::Embeddings => {
                let input = number("prompt_tokens");
                (input, input.map(|_| 0), number("total_tokens"))
            }
            Self::Rerank => {
                let input = number("input_tokens");
                (input, input.map(|_| 0), None)
            }
            Self::Chat => (
                number("prompt_tokens"),
                number("completion_tokens"),
                number("total_tokens"),
            ),
            Self::Responses | Self::ResponsesCount | Self::ResponsesGet | Self::ResponsesDelete => {
                (
                    number("input_tokens"),
                    number("output_tokens"),
                    number("total_tokens"),
                )
            }
            Self::Messages | Self::MessagesCount => {
                let optional = |key: &str| match source.get(key) {
                    None => Some(0),
                    Some(value) => value.as_u64(),
                };
                let input = number("input_tokens")
                    .and_then(|n| n.checked_add(optional("cache_creation_input_tokens")?))
                    .and_then(|n| n.checked_add(optional("cache_read_input_tokens")?));
                let output = number("output_tokens");
                (input, output, None)
            }
            Self::GeminiGenerate | Self::GeminiStream | Self::GeminiCount => {
                let thoughts = match source.get("thoughtsTokenCount") {
                    None => Some(0),
                    Some(value) => value.as_u64(),
                };
                let tool_input = match source.get("toolUsePromptTokenCount") {
                    None => Some(0),
                    Some(value) => value.as_u64(),
                };
                let output = number("candidatesTokenCount").and_then(|n| n.checked_add(thoughts?));
                (
                    number("promptTokenCount").and_then(|n| n.checked_add(tool_input?)),
                    output,
                    number("totalTokenCount"),
                )
            }
        };
        let mut result = Map::new();
        for (key, value) in [
            ("prompt_tokens", prompt),
            ("completion_tokens", completion),
            ("total_tokens", total),
        ] {
            if let Some(value) = value {
                result.insert(key.into(), value.into());
            }
        }
        let invalid = |key: &str| source.get(key).is_some_and(|v| v.as_u64().is_none());
        if let Some((raw_input, raw_output, raw_total)) = match self {
            Self::Chat => Some(("prompt_tokens", "completion_tokens", "total_tokens")),
            Self::Responses | Self::ResponsesCount | Self::ResponsesGet | Self::ResponsesDelete => {
                Some(("input_tokens", "output_tokens", "total_tokens"))
            }
            _ => None,
        } {
            for (raw, normalized) in [
                (raw_input, "prompt_tokens"),
                (raw_output, "completion_tokens"),
                (raw_total, "total_tokens"),
            ] {
                if invalid(raw) {
                    result.insert(normalized.into(), Value::Null);
                }
            }
        }
        if matches!(self, Self::Messages | Self::MessagesCount)
            && (invalid("cache_creation_input_tokens")
                || invalid("cache_read_input_tokens")
                || (source.get("input_tokens").is_some() && prompt.is_none()))
        {
            result.insert("prompt_tokens".into(), Value::Null);
        }
        if matches!(self, Self::Messages | Self::MessagesCount) && invalid("output_tokens") {
            result.insert("completion_tokens".into(), Value::Null);
        }
        if matches!(
            self,
            Self::GeminiGenerate | Self::GeminiStream | Self::GeminiCount
        ) {
            if invalid("toolUsePromptTokenCount")
                || (source.get("promptTokenCount").is_some() && prompt.is_none())
                || (source.get("toolUsePromptTokenCount").is_some()
                    && source.get("promptTokenCount").is_none())
            {
                result.insert("prompt_tokens".into(), Value::Null);
            }
            if invalid("thoughtsTokenCount")
                || (source.get("candidatesTokenCount").is_some() && completion.is_none())
                || (source.get("thoughtsTokenCount").is_some()
                    && source.get("candidatesTokenCount").is_none())
            {
                result.insert("completion_tokens".into(), Value::Null);
            }
            if invalid("totalTokenCount") {
                result.insert("total_tokens".into(), Value::Null);
            }
        }
        let cached = match self.protocol() {
            Protocol::ChatCompletions => source
                .pointer("/prompt_tokens_details/cached_tokens")
                .and_then(Value::as_u64),
            Protocol::Responses | Protocol::ResponsesWebSocket => source
                .pointer("/input_tokens_details/cached_tokens")
                .and_then(Value::as_u64),
            Protocol::Messages => number("cache_read_input_tokens"),
            Protocol::Gemini => number("cachedContentTokenCount"),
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
            | Protocol::BedrockConverse
            | Protocol::BedrockInvoke => None,
        };
        if let Some(cached) = cached {
            result.insert("cached_input_tokens".into(), cached.into());
        } else if (self.protocol() == Protocol::Messages && invalid("cache_read_input_tokens"))
            || (self.protocol() == Protocol::Gemini && invalid("cachedContentTokenCount"))
            || matches!(
                self.protocol(),
                Protocol::ChatCompletions | Protocol::Responses
            ) && source
                .get(if self.protocol() == Protocol::ChatCompletions {
                    "prompt_tokens_details"
                } else {
                    "input_tokens_details"
                })
                .is_some_and(|details| {
                    !details.is_null()
                        && (details.as_object().is_none()
                            || details
                                .get("cached_tokens")
                                .is_some_and(|v| v.as_u64().is_none()))
                })
        {
            result.insert("cached_input_tokens".into(), Value::Null);
        }
        if self.protocol() == Protocol::Messages
            && let Some(written) = number("cache_creation_input_tokens")
        {
            result.insert("cache_write_input_tokens".into(), written.into());
        } else if self.protocol() == Protocol::Messages && invalid("cache_creation_input_tokens") {
            result.insert("cache_write_input_tokens".into(), Value::Null);
        }
        (!result.is_empty()).then_some(Value::Object(result))
    }

    pub fn stream_end(self, value: &Value) -> Option<u16> {
        let kind = value.get("type").and_then(Value::as_str);
        match self {
            Self::Responses => match kind {
                Some("response.completed" | "response.incomplete") => Some(200),
                Some("response.failed") => Some(502),
                _ => None,
            },
            Self::Messages if kind == Some("message_stop") => Some(200),
            _ => None,
        }
    }

    pub fn conversion_json_terminal(self, value: &Value) -> bool {
        if !self.valid_reply(value) || value.get("error").is_some_and(|v| !v.is_null()) {
            return false;
        }
        let id = || {
            value
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.is_empty())
        };
        match self {
            Self::Chat => {
                id() && value
                    .get("choices")
                    .and_then(Value::as_array)
                    .is_some_and(|choices| {
                        choices.len() == 1
                            && choices[0].get("index").and_then(Value::as_u64) == Some(0)
                            && matches!(
                                choices[0].get("finish_reason").and_then(Value::as_str),
                                Some("stop" | "length" | "tool_calls" | "content_filter")
                            )
                            && choices[0].pointer("/message/role").and_then(Value::as_str)
                                == Some("assistant")
                    })
            }
            Self::Responses => {
                id() && match value.get("status").and_then(Value::as_str) {
                    Some("completed") => value.get("incomplete_details").is_none_or(Value::is_null),
                    Some("incomplete") => value
                        .pointer("/incomplete_details/reason")
                        .and_then(Value::as_str)
                        .is_some_and(|v| !v.is_empty()),
                    _ => false,
                }
            }
            Self::Messages => {
                id() && value.get("type").and_then(Value::as_str) == Some("message")
                    && value.get("role").and_then(Value::as_str) == Some("assistant")
                    && match value.get("stop_reason").and_then(Value::as_str) {
                        Some("stop_sequence") => value
                            .get("stop_sequence")
                            .and_then(Value::as_str)
                            .is_some_and(|v| !v.is_empty()),
                        Some("end_turn" | "max_tokens" | "tool_use" | "refusal") => {
                            value.get("stop_sequence").is_none_or(Value::is_null)
                        }
                        _ => false,
                    }
            }
            Self::GeminiGenerate => {
                value
                    .get("responseId")
                    .is_none_or(|id| id.as_str().is_some_and(|v| !v.is_empty()))
                    && value
                        .get("candidates")
                        .and_then(Value::as_array)
                        .is_some_and(|candidates| {
                            candidates.len() == 1
                                && candidates[0]
                                    .get("index")
                                    .is_none_or(|v| v.as_u64() == Some(0))
                                && matches!(
                                    candidates[0].get("finishReason").and_then(Value::as_str),
                                    Some(
                                        "STOP"
                                            | "MAX_TOKENS"
                                            | "SAFETY"
                                            | "RECITATION"
                                            | "LANGUAGE"
                                            | "OTHER"
                                            | "BLOCKLIST"
                                            | "PROHIBITED_CONTENT"
                                            | "SPII"
                                            | "MALFORMED_FUNCTION_CALL"
                                    )
                                )
                        })
            }
            _ => false,
        }
    }

    pub fn gemini_finished(self, value: &Value) -> bool {
        self == Self::GeminiStream
            && (value
                .pointer("/promptFeedback/blockReason")
                .is_some_and(Value::is_string)
                || value
                    .get("candidates")
                    .and_then(Value::as_array)
                    .is_some_and(|candidates| {
                        !candidates.is_empty()
                            && candidates.iter().all(|candidate| {
                                candidate
                                    .get("finishReason")
                                    .and_then(Value::as_str)
                                    .is_some_and(|reason| {
                                        !reason.is_empty() && reason != "FINISH_REASON_UNSPECIFIED"
                                    })
                            })
                    }))
    }

    pub fn stream_error(self, value: &Value) -> bool {
        value.get("error").is_some_and(|v| !v.is_null())
            || value.get("type").and_then(Value::as_str) == Some("error")
    }

    pub fn external_context(self, body: &Value) -> bool {
        fn present(value: Option<&Value>) -> bool {
            value.is_some_and(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.is_empty()))
        }
        fn reference(value: &Value) -> bool {
            match value {
                Value::Array(items) => items.iter().any(reference),
                Value::Object(object) => {
                    (object.get("type").and_then(Value::as_str) == Some("item_reference")
                        && present(object.get("id")))
                        || present(object.get("file_id"))
                        || object.values().any(reference)
                }
                _ => false,
            }
        }
        match self {
            Self::Responses | Self::ResponsesCount | Self::ResponsesGet | Self::ResponsesDelete => {
                present(body.get("conversation"))
                    || body.get("background") == Some(&Value::Bool(true))
                    || body.get("input").is_some_and(reference)
            }
            Self::Messages | Self::MessagesCount => {
                present(body.get("container")) || body.get("messages").is_some_and(reference)
            }
            Self::GeminiGenerate | Self::GeminiStream | Self::GeminiCount => {
                present(
                    body.get("cachedContent")
                        .or_else(|| body.get("cached_content")),
                ) || ["generateContentRequest", "generate_content_request"]
                    .iter()
                    .any(|key| {
                        body.get(*key).is_some_and(|v| {
                            present(v.get("cachedContent").or_else(|| v.get("cached_content")))
                        })
                    })
            }
            Self::Chat
            | Self::Embeddings
            | Self::Rerank
            | Self::ImageGenerate
            | Self::ImageEdit
            | Self::Speech
            | Self::Transcribe
            | Self::TranslateAudio
            | Self::JobCreate
            | Self::JobGet
            | Self::JobDelete
            | Self::JobArtifact
            | Self::JobContent
            | Self::JobRetain
            | Self::Realtime
            | Self::Moderations
            | Self::BedrockConverse
            | Self::BedrockConverseStream
            | Self::BedrockCountTokens
            | Self::SystemOne
            | Self::BedrockInvoke
            | Self::BedrockInvokeStream
            | Self::GeminiCacheCreate
            | Self::GeminiCacheGet
            | Self::GeminiCacheUpdate
            | Self::GeminiCacheDelete => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn paths_and_stream_modes_are_operation_specific() {
        let url = Operation::GeminiStream
            .path("https://example.test/v1beta/", "vendor/model")
            .unwrap();
        assert_eq!(
            url.as_str(),
            "https://example.test/v1beta/models/vendor%2Fmodel:streamGenerateContent?alt=sse"
        );
        assert_eq!(
            Operation::parse_model_action("model:countTokens"),
            Some(("model", Operation::GeminiCount))
        );
        assert_eq!(Operation::parse_model_action(":countTokens"), None);
        assert_eq!(Operation::Chat.streaming(&json!({"stream":"yes"})), None);
        assert_eq!(Operation::GeminiStream.streaming(&json!({})), Some(true));
    }

    #[test]
    fn aliases_and_usage_cover_nested_stream_events() {
        let mut event = json!({"type":"message_start","message":{"model":"private","usage":{"input_tokens":10,"cache_read_input_tokens":3}}});
        assert_eq!(
            Operation::Messages.usage(&event),
            Some(json!({"prompt_tokens":13,"cached_input_tokens":3}))
        );
        Operation::Messages.rewrite_reply(&mut event, "public");
        assert_eq!(event["message"]["model"], "public");
        assert_eq!(
            Operation::Messages.usage(&json!({"type":"message_delta","usage":{"output_tokens":7}})),
            Some(json!({"completion_tokens":7}))
        );
        assert_eq!(Operation::GeminiStream.usage(&json!({"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":3,"thoughtsTokenCount":2,"totalTokenCount":10}})), Some(json!({"prompt_tokens":5,"completion_tokens":5,"total_tokens":10})));
    }

    #[test]
    fn terminal_errors_and_scoped_references() {
        assert_eq!(
            Operation::Responses.stream_end(&json!({"type":"response.completed"})),
            Some(200)
        );
        assert_eq!(
            Operation::Responses.stream_end(&json!({"type":"response.failed"})),
            Some(502)
        );
        assert_eq!(
            Operation::Messages.stream_end(&json!({"type":"message_stop"})),
            Some(200)
        );
        assert!(
            Operation::GeminiStream
                .gemini_finished(&json!({"candidates":[{"finishReason":"STOP"}]}))
        );
        assert!(
            Operation::Responses
                .external_context(&json!({"input":[{"type":"item_reference","id":"item_1"}]}))
        );
        assert!(
            !Operation::Responses
                .external_context(&json!({"input":[{"type":"message","content":"hello"}]}))
        );
        assert!(
            Operation::GeminiGenerate
                .external_context(&json!({"cachedContent":"cachedContents/1"}))
        );
    }
    #[test]
    fn embedding_and_rerank_validate_and_normalize_usage() {
        assert!(Operation::Embeddings.valid_request(&json!({"input":[[0,2],[3]]})));
        assert!(Operation::Embeddings.valid_request(&json!({"input":["a","b"]})));
        assert!(!Operation::Embeddings.valid_request(&json!({"input":["a",1]})));
        assert!(!Operation::Embeddings.valid_request(&json!({"input":[]})));
        assert!(Operation::Rerank.valid_request(&json!({"query":"q","documents":["a"],"top_n":1})));
        assert!(
            !Operation::Rerank.valid_request(&json!({"query":"q","documents":["a"],"top_n":0}))
        );
        assert_eq!(Operation::Rerank.streaming(&json!({"stream":true})), None);
        let embeddings = json!({"object":"list","data":[{"object":"embedding","index":0,"embedding":"AA=="}],"usage":{"prompt_tokens":3,"total_tokens":3}});
        assert!(Operation::Embeddings.valid_reply(&embeddings));
        assert_eq!(
            Operation::Embeddings.usage(&embeddings),
            Some(json!({"prompt_tokens":3,"completion_tokens":0,"total_tokens":3}))
        );
        assert_eq!(
            Operation::Embeddings.usage(&json!({"usage":{"total_tokens":3}})),
            Some(json!({"total_tokens":3}))
        );
        let rerank = json!({"results":[{"index":0,"relevance_score":0.7}],"meta":{"billed_units":{"input_tokens":8,"search_units":1}}});
        assert!(Operation::Rerank.valid_reply(&rerank));
        assert_eq!(
            Operation::Rerank.usage(&rerank),
            Some(json!({"prompt_tokens":8,"completion_tokens":0}))
        );
        assert_eq!(
            Operation::Rerank.usage(&json!({"meta":{"billed_units":{"search_units":1}}})),
            None
        );
    }
    #[test]
    fn synchronous_media_validation_and_usage() {
        assert!(Operation::ImageGenerate.valid_request(&json!({"prompt":"a"})));
        assert!(!Operation::ImageGenerate.valid_request(&json!({"prompt":"a","partial_images":1})));
        assert_eq!(
            Operation::ImageGenerate.streaming(&json!({"stream":true})),
            None
        );
        assert!(Operation::ImageGenerate.valid_reply(
            &json!({"created":1,"data":[{"b64_json":"YWJj","revised_prompt":"hello"}]})
        ));
        assert!(
            Operation::ImageGenerate
                .valid_reply(&json!({"created":1,"data":[{"url":"https://example.test/image"}]}))
        );
        assert!(!Operation::ImageGenerate.valid_reply(&json!({"created":1,"data":[{}]})));
        assert_eq!(
            Operation::ImageGenerate.usage(&json!({"usage":{"total_tokens":9}})),
            Some(json!({"total_tokens":9}))
        );
        assert_eq!(
            Operation::ImageGenerate
                .usage(&json!({"usage":{"input_tokens":4,"output_tokens":5,"total_tokens":9}})),
            Some(json!({"prompt_tokens":4,"completion_tokens":5,"total_tokens":9}))
        );
        assert!(Operation::Speech.valid_request(&json!({"input":"hello","voice":"alloy"})));
        assert!(!Operation::Speech.valid_request(&json!({"input":"hello","voice":{"id":"v"}})));
        assert!(
            !Operation::Speech
                .valid_request(&json!({"input":"hello","voice":"alloy","stream_format":"sse"}))
        );
        assert_eq!(
            Operation::Speech.usage(&json!({"usage":{"input_tokens":1}})),
            None
        );
    }
    #[test]
    fn upload_media_paths_validation_and_usage() {
        assert!(Operation::ImageEdit.is_upload());
        assert!(Operation::Transcribe.is_audio_upload());
        assert!(!Operation::ImageEdit.is_audio_upload());
        assert_eq!(
            Operation::ImageEdit
                .path("https://example.test/v1/", "ignored")
                .unwrap()
                .path(),
            "/v1/images/edits"
        );
        assert_eq!(
            Operation::TranslateAudio
                .path("https://example.test/v1/", "ignored")
                .unwrap()
                .path(),
            "/v1/audio/translations"
        );
        assert!(Operation::ImageEdit.valid_request(&json!({"prompt":"edit"})));
        assert!(!Operation::ImageEdit.valid_request(&json!({"prompt":"edit","partial_images":1})));
        assert_eq!(
            Operation::Transcribe.streaming(&json!({"stream":true})),
            None
        );
        assert!(Operation::Transcribe.valid_reply(&json!({"text":"hello"})));
        assert!(!Operation::TranslateAudio.valid_reply(&json!({"text":123})));
        assert_eq!(
            Operation::Transcribe.usage(&json!({"usage":{"type":"duration","seconds":12}})),
            None
        );
        assert_eq!(
            Operation::Transcribe
                .usage(&json!({"usage":{"input_tokens":3,"output_tokens":4,"total_tokens":7}})),
            Some(json!({"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}))
        );
    }
    #[test]
    fn job_paths_validation_and_safe_inputs() {
        assert!(Operation::JobCreate.is_job());
        assert!(Operation::JobGet.is_job_resource());
        assert!(!Operation::JobCreate.is_job_resource());
        assert_eq!(
            Operation::JobGet
                .path("https://example.test/v3/", "task-123")
                .unwrap()
                .path(),
            "/v3/contents/generations/tasks/task-123"
        );
        assert!(
            Operation::JobGet
                .path("https://example.test/v3/", "../bad")
                .is_none()
        );
        let request = json!({"content":[{"type":"text","text":"hello"},{"type":"image_url","image_url":{"url":"https://example.test/image"}}]});
        assert!(Operation::JobCreate.valid_request(&request));
        assert!(!Operation::JobCreate.valid_request(
            &json!({"content":[{"type":"image_url","image_url":{"url":"asset://private"}}]})
        ));
        assert!(!Operation::JobCreate.valid_request(
            &json!({"content":[{"type":"text","text":"hello"}],"draft_task_id":"private"})
        ));
        assert!(!Operation::JobCreate.valid_request(&json!({"content":[{"type":"text","text":"hello"}],"callback_url":"https://example.test"})));
        assert!(
            Operation::JobGet
                .valid_reply(&json!({"id":"task-123","status":"running","error":null}))
        );
        assert!(Operation::JobDelete.valid_reply(&json!({})));
    }
    #[test]
    fn realtime_path_encodes_model_query() {
        let url = Operation::Realtime
            .path("https://example.test/v1/", "private/model name")
            .unwrap();
        assert_eq!(url.path(), "/v1/realtime");
        assert_eq!(
            url.query_pairs().find(|(key, _)| key == "model").unwrap().1,
            "private/model name"
        );
        assert!(Operation::Realtime.is_billable());
        assert_eq!(Operation::Realtime.streaming(&json!({})), Some(true));
    }
    #[test]
    fn gemini_cache_resources_and_scoped_inputs() {
        let create =
            json!({"model":"alias","contents":[{"parts":[{"text":"hello"}]}],"ttl":"3600s"});
        assert!(Operation::GeminiCacheCreate.valid_request(&create));
        assert!(!Operation::GeminiCacheCreate.valid_request(
            &json!({"contents":[{"parts":[{"fileData":{"fileUri":"files/private"}}]}]})
        ));
        assert!(
            !Operation::GeminiCacheCreate
                .valid_request(&json!({"name":"cachedContents/private","contents":[{}]}))
        );
        assert!(
            !Operation::GeminiCacheCreate
                .valid_request(&json!({"contents":[{}],"ttl":"1s","expireTime":"x"}))
        );
        assert!(Operation::GeminiCacheUpdate.valid_request(&json!({"ttl":"30s"})));
        assert!(
            !Operation::GeminiCacheUpdate.valid_request(&json!({"ttl":"30s","expireTime":"x"}))
        );
        assert_eq!(
            Operation::GeminiCacheGet
                .path("https://example.test/v1beta/", "cache123")
                .unwrap()
                .path(),
            "/v1beta/cachedContents/cache123"
        );
        assert!(
            Operation::GeminiCacheCreate.valid_reply(&json!({"name":"cachedContents/cache123"}))
        );
        assert!(
            !Operation::GeminiCacheCreate.valid_reply(&json!({"name":"cachedContents/../bad"}))
        );
        assert!(Operation::GeminiCacheDelete.valid_reply(&json!({})));
        let mut rewritten = create;
        Operation::GeminiCacheCreate.rewrite_request(&mut rewritten, "real");
        assert_eq!(rewritten["model"], "models/real");
    }
    #[test]
    fn moderation_validates_inputs_and_results() {
        assert!(!Operation::Moderations.is_billable());
        assert_eq!(
            Operation::Moderations
                .path("https://example.test/v1/", "alias")
                .unwrap()
                .path(),
            "/v1/moderations"
        );
        assert_eq!(
            Operation::Moderations.streaming(&json!({"stream":true})),
            None
        );
        let mut request = json!({"input":"hello","stream":false});
        Operation::Moderations.rewrite_request(&mut request, "real");
        assert_eq!(request, json!({"input":"hello","model":"real"}));
        assert!(Operation::Moderations.valid_request(&json!({"input":[{"type":"text","text":"hello"},{"type":"image_url","image_url":{"url":"data:image/png;base64,YWJj"}}]})));
        assert!(
            !Operation::Moderations
                .valid_request(&json!({"input":["ok",{"type":"text","text":"mixed"}]}))
        );
        assert!(!Operation::Moderations.valid_request(
            &json!({"input":[{"type":"image_url","image_url":{"url":"file:///secret"}}]})
        ));
        assert!(!Operation::Moderations.valid_request(&json!({"input":[{"type":"image_url","image_url":{"url":"data:image/png;base64,A==="}}]})));
        assert!(
            Operation::Moderations.valid_reply(
                &json!({"results":[{"flagged":false,"categories":{"violence":false}}]})
            )
        );
        assert!(!Operation::Moderations.valid_reply(&json!({"results":[{"flagged":"false"}]})));
    }
    #[test]
    fn bedrock_invoke_preserves_payload_and_accounts_for_known_response_formats() {
        let op = Operation::BedrockInvoke;
        let input = json!({"model":"provider-field", "inputText":"example"});
        let mut outbound = input.clone();
        op.rewrite_request(&mut outbound, "route-model");
        assert_eq!(outbound, input);
        assert!(
            !op.valid_request(&json!({"image":{"source":{"s3Location":{"uri":"s3://example"}}}}))
        );
        assert_eq!(
            op.usage(&json!({"inputTextTokenCount":4,"embedding":[1.0]}))
                .unwrap()["completion_tokens"],
            0
        );
        assert_eq!(
            op.usage(&json!({"prompt_token_count":3,"generation_token_count":2}))
                .unwrap()["total_tokens"],
            5
        );
        assert_eq!(
            op.usage(
                &json!({"inputTextTokenCount":4,"results":[{"tokenCount":1},{"tokenCount":2}]})
            )
            .unwrap()["completion_tokens"],
            3
        );
        let input = json!({"type":"message","usage":{"input_tokens":4,"output_tokens":2,"cache_read_input_tokens":3,"cache_creation_input_tokens":1}});
        let usage = op.usage(&input).unwrap();
        assert_eq!(usage["prompt_tokens"], 8);
        assert_eq!(usage["cache_write_input_tokens"], 1);
        assert!(op.usage(&json!({"unrecognizedUsage":123})).is_none());
    }

    #[test]
    fn public_usage_preserves_unknown_invalid_components_and_tool_input() {
        let claude = Operation::Messages.usage(&json!({"usage":{"input_tokens":4,"output_tokens":2,"cache_creation_input_tokens":3,"cache_read_input_tokens":1}})).unwrap();
        assert_eq!(claude["prompt_tokens"], 8);
        assert_eq!(claude["cached_input_tokens"], 1);
        assert_eq!(claude["cache_write_input_tokens"], 3);
        for field in ["cache_creation_input_tokens", "cache_read_input_tokens"] {
            let mut value = json!({"usage":{"input_tokens":4,"output_tokens":2}});
            value["usage"][field] = json!("invalid");
            let usage = Operation::Messages.usage(&value).unwrap();
            assert_eq!(usage.get("prompt_tokens"), Some(&Value::Null));
            assert_eq!(usage["completion_tokens"], 2);
        }
        let gemini = Operation::GeminiGenerate.usage(&json!({"usageMetadata":{"promptTokenCount":4,"toolUsePromptTokenCount":3,"candidatesTokenCount":2,"thoughtsTokenCount":1,"totalTokenCount":10}})).unwrap();
        assert_eq!(gemini["prompt_tokens"], 7);
        assert_eq!(gemini["completion_tokens"], 3);
        assert_eq!(gemini["total_tokens"], 10);
        let invalid = Operation::GeminiGenerate.usage(&json!({"usageMetadata":{"promptTokenCount":4,"toolUsePromptTokenCount":"bad","candidatesTokenCount":2,"thoughtsTokenCount":"bad","totalTokenCount":10}})).unwrap();
        assert_eq!(invalid.get("prompt_tokens"), Some(&Value::Null));
        assert_eq!(invalid.get("completion_tokens"), Some(&Value::Null));
        assert_eq!(invalid["total_tokens"], 10);
    }

    #[test]
    fn claude_usage_comes_only_from_authoritative_event_locations() {
        let start = json!({"type":"message_start","usage":{"input_tokens":999},"message":{"usage":{"input_tokens":3,"output_tokens":0,"cache_read_input_tokens":1}}});
        let usage = Operation::Messages.usage(&start).unwrap();
        assert_eq!(usage["prompt_tokens"], 4);
        assert_eq!(usage["completion_tokens"], 0);
        for kind in [
            "ping",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "message_stop",
            "error",
        ] {
            assert!(Operation::Messages.usage(&json!({"type":kind,"usage":{"input_tokens":999,"output_tokens":0,"cache_read_input_tokens":"bad"}})).is_none());
        }
        let delta = json!({"type":"message_delta","usage":{"input_tokens":5,"output_tokens":2,"cache_read_input_tokens":2,"cache_creation_input_tokens":1}});
        let usage = Operation::Messages.usage(&delta).unwrap();
        assert_eq!(usage["prompt_tokens"], 8);
        assert_eq!(usage["completion_tokens"], 2);
        assert_eq!(usage["cache_write_input_tokens"], 1);
        assert!(
            Operation::Messages
                .usage(&json!({"type":"message","usage":{"input_tokens":3,"output_tokens":2}}))
                .is_some()
        );
        assert!(
            Operation::MessagesCount
                .usage(&json!({"usage":{"input_tokens":3}}))
                .is_some()
        );
    }

    #[test]
    fn responses_reply_accepts_null_error_but_not_failure() {
        let mut response = json!({"id":"resp","status":"completed","output":[],"error":null});
        assert!(Operation::Responses.valid_reply(&response));
        assert!(Operation::Responses.conversion_json_terminal(&response));
        response["error"] = json!({"code":"failed","message":"failed"});
        assert!(!Operation::Responses.valid_reply(&response));
        assert!(!Operation::Responses.conversion_json_terminal(&response));
        assert!(!Operation::Chat.valid_reply(&json!({"choices":[],"error":null})));
    }

    #[test]
    fn bedrock_invoke_stream_uses_authoritative_chunk_usage_without_stale_totals() {
        let op = Operation::bedrock_invoke_chunk_usage;
        let start = json!({"type":"message_start","message":{"type":"message","usage":{
            "input_tokens":2,"cache_read_input_tokens":1,"cache_creation_input_tokens":3,"output_tokens":1
        }}});
        let usage = op(&start).unwrap();
        assert_eq!(usage["prompt_tokens"], 6);
        assert_eq!(usage["cache_write_input_tokens"], 3);
        assert!(usage.get("total_tokens").is_none());
        assert!(usage.get("completion_tokens").is_none());
        let end = json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}});
        assert_eq!(op(&end).unwrap()["completion_tokens"], 7);
        assert!(op(&json!({"outputText":"ongoing","totalOutputTextTokenCount":8})).is_none());
    }

    #[test]
    fn bedrock_operations_preserve_native_body_and_usage() {
        let url = Operation::BedrockConverse
            .path(
                "https://example.test/",
                "arn:aws:bedrock:region:acct:inference-profile/vendor/model",
            )
            .unwrap();
        assert!(url.path().starts_with("/model/arn:aws:bedrock:"));
        assert!(url.path().ends_with("/converse"));
        assert!(url.path().contains("%2F"));
        let mut request =
            json!({"model":"alias","messages":[{"role":"user","content":[{"text":"hi"}]}]});
        assert!(Operation::BedrockConverse.valid_request(&request));
        Operation::BedrockConverse.rewrite_request(&mut request, "real");
        assert!(request.get("model").is_none());
        assert_eq!(
            Operation::BedrockConverseStream.streaming(&request),
            Some(true)
        );
        assert!(!Operation::BedrockCountTokens.is_billable());
        assert!(Operation::BedrockCountTokens.valid_request(
            &json!({"input":{"converse":{"messages":[{"role":"user","content":[{"text":"hi"}]}]}}})
        ));
        assert!(
            !Operation::BedrockCountTokens
                .valid_request(&json!({"input":{"invokeModel":{"body":"x"}}}))
        );
        let usage = json!({"usage":{"inputTokens":5,"cacheReadInputTokens":3,"cacheWriteInputTokens":2,"outputTokens":4,"totalTokens":9}});
        assert_eq!(
            Operation::BedrockConverse.usage(&usage),
            Some(
                json!({"prompt_tokens":10,"cached_input_tokens":3,"cache_write_input_tokens":2,"completion_tokens":4,"total_tokens":14})
            )
        );
    }
}
