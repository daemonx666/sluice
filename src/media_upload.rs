use crate::protocol::Operation;
use axum::{extract::Request, http::header};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use multer::{Constraints, Error, Multipart, SizeLimit};
use reqwest::multipart::{Form, Part};
use serde_json::{Map, Value};
use std::collections::HashSet;

const MAX_BODY: u64 = 32 * 1024 * 1024;
const MAX_FILE: u64 = 25 * 1024 * 1024;
const MAX_FIELDS: usize = 96;
const MAX_TEXT: usize = 128 * 1024;
const MAX_IMAGES: usize = 16;

pub enum UploadError {
    Invalid,
    TooLarge,
}

impl From<Error> for UploadError {
    fn from(error: Error) -> Self {
        match error {
            Error::FieldSizeExceeded { .. } | Error::StreamSizeExceeded { .. } => Self::TooLarge,
            _ => Self::Invalid,
        }
    }
}

enum Field {
    File {
        name: String,
        filename: String,
        content_type: String,
        bytes: Bytes,
    },
    Text {
        name: String,
        value: String,
    },
}

pub struct Upload(Vec<Field>);

enum FileRole {
    Image,
    Mask,
    Audio,
}

impl FileRole {
    fn for_field(operation: Operation, name: &str) -> Option<Self> {
        match (operation, name) {
            (Operation::ImageEdit, "image" | "image[]") => Some(Self::Image),
            (Operation::ImageEdit, "mask") => Some(Self::Mask),
            (operation, "file") if operation.is_audio_upload() => Some(Self::Audio),
            _ => None,
        }
    }

    fn accepts(&self, mime: &str) -> bool {
        if mime == "application/octet-stream" {
            return true;
        }
        match self {
            Self::Image | Self::Mask => mime.starts_with("image/") && mime != "image/svg+xml",
            Self::Audio => mime.starts_with("audio/") || matches!(mime, "video/mp4" | "video/webm"),
        }
    }
}

fn metadata_value(
    operation: Operation,
    name: &str,
    value: &str,
) -> Option<Result<Value, UploadError>> {
    Some(match name {
        "model" | "prompt" => Ok(Value::String(value.to_owned())),
        "response_format" => {
            if operation.is_audio_upload()
                && !matches!(
                    value,
                    "json" | "verbose_json" | "diarized_json" | "text" | "srt" | "vtt"
                )
            {
                Err(UploadError::Invalid)
            } else {
                Ok(Value::String(value.to_owned()))
            }
        }
        "stream" => value
            .parse::<bool>()
            .map(Value::Bool)
            .map_err(|_| UploadError::Invalid),
        "partial_images" => value
            .parse::<u64>()
            .map(Value::from)
            .map_err(|_| UploadError::Invalid),
        _ => return None,
    })
}

impl Upload {
    pub async fn parse(req: Request, operation: Operation) -> Result<(Value, Self), UploadError> {
        let mut types = req.headers().get_all(header::CONTENT_TYPE).iter();
        let content_type = types
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or(UploadError::Invalid)?;
        if types.next().is_some() {
            return Err(UploadError::Invalid);
        }
        let boundary = multer::parse_boundary(content_type)?;
        if boundary.is_empty() || boundary.len() > 70 {
            return Err(UploadError::Invalid);
        }
        let mut reader = Multipart::with_constraints(
            req.into_body().into_data_stream(),
            boundary,
            Constraints::new()
                .size_limit(SizeLimit::new().whole_stream(MAX_BODY).per_field(MAX_FILE)),
        );
        let mut fields = Vec::new();
        let mut metadata = Map::new();
        let mut seen_files = HashSet::new();
        let mut images = 0usize;
        let mut audio = false;
        let mut count = 0;
        while let Some(field) = reader.next_field().await? {
            if count == MAX_FIELDS {
                return Err(UploadError::TooLarge);
            }
            count += 1;
            let name = field
                .name()
                .filter(|name| {
                    !name.is_empty()
                        && name.len() <= 64
                        && name
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || b"_-[]".contains(&byte))
                })
                .ok_or(UploadError::Invalid)?
                .to_owned();
            if let Some(role) = FileRole::for_field(operation, &name) {
                let filename = field
                    .file_name()
                    .filter(|filename| {
                        !filename.is_empty()
                            && filename.len() <= 255
                            && !filename.chars().any(char::is_control)
                    })
                    .ok_or(UploadError::Invalid)?
                    .to_owned();
                let content_type = field
                    .content_type()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "application/octet-stream".into());
                let mime = content_type.split(';').next().ok_or(UploadError::Invalid)?;
                if !role.accepts(mime) {
                    return Err(UploadError::Invalid);
                }
                match role {
                    FileRole::Image => {
                        images += 1;
                        if images > MAX_IMAGES {
                            return Err(UploadError::TooLarge);
                        }
                    }
                    FileRole::Audio | FileRole::Mask => {
                        if !seen_files.insert(name.clone()) {
                            return Err(UploadError::Invalid);
                        }
                        audio |= matches!(role, FileRole::Audio);
                    }
                }
                let bytes = field.bytes().await?;
                if bytes.is_empty() {
                    return Err(UploadError::Invalid);
                }
                fields.push(Field::File {
                    name,
                    filename,
                    content_type,
                    bytes,
                });
            } else {
                if field.file_name().is_some()
                    || matches!(
                        name.as_str(),
                        "file" | "file_id" | "image" | "image[]" | "mask" | "image_url"
                    )
                {
                    return Err(UploadError::Invalid);
                }
                let raw = field.bytes().await?;
                if raw.len() > MAX_TEXT {
                    return Err(UploadError::TooLarge);
                }
                let value = std::str::from_utf8(&raw)
                    .map_err(|_| UploadError::Invalid)?
                    .to_owned();
                if let Some(parsed) = metadata_value(operation, &name, &value)
                    && metadata.insert(name.clone(), parsed?).is_some()
                {
                    return Err(UploadError::Invalid);
                }
                if name != "model" {
                    fields.push(Field::Text { name, value });
                }
            }
        }
        if (operation == Operation::ImageEdit && images == 0)
            || (operation.is_audio_upload() && !audio)
        {
            return Err(UploadError::Invalid);
        }
        Ok((Value::Object(metadata), Self(fields)))
    }

    pub async fn encode(&self, model: &str) -> Result<(String, Bytes), reqwest::Error> {
        let mut form = Form::new()
            .percent_encode_noop()
            .text("model", model.to_owned());
        for field in &self.0 {
            form = match field {
                Field::Text { name, value } => form.text(name.clone(), value.clone()),
                Field::File {
                    name,
                    filename,
                    content_type,
                    bytes,
                } => form.part(
                    name.clone(),
                    Part::stream_with_length(bytes.clone(), bytes.len() as u64)
                        .file_name(filename.clone())
                        .mime_str(content_type)?,
                ),
            };
        }
        let content_type = format!("multipart/form-data; boundary={}", form.boundary());
        let mut stream = std::pin::pin!(form.into_stream());
        let mut body = BytesMut::new();
        while let Some(chunk) = stream.next().await {
            body.extend_from_slice(&chunk?);
        }
        Ok((content_type, body.freeze()))
    }
}

pub fn transcript_content_type(input: &Value) -> Option<&'static str> {
    match input.get("response_format").and_then(Value::as_str) {
        Some("text" | "srt") => Some("text/plain; charset=utf-8"),
        Some("vtt") => Some("text/vtt; charset=utf-8"),
        _ => None,
    }
}

pub fn is_text_transcript(headers: &axum::http::HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = values.next().and_then(|v| v.to_str().ok()) else {
        return false;
    };
    values.next().is_none()
        && value.split(';').next().is_some_and(|mime| {
            ["text/plain", "text/vtt", "application/x-subrip", "text/srt"]
                .iter()
                .any(|expected| mime.trim().eq_ignore_ascii_case(expected))
        })
}
