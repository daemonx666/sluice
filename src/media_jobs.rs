use crate::{
    media_jobs_store::{JobRecord, JobState, JobStore},
    protocol::Operation,
    response_store::StoredResponse,
};
use axum::http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout_at};

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VideoProvider {
    #[default]
    Seedance,
    Grok,
}

impl VideoProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Seedance => "seedance",
            Self::Grok => "grok",
        }
    }

    pub fn from_storage(value: &str) -> Option<Self> {
        match value {
            "seedance" => Some(Self::Seedance),
            "grok" => Some(Self::Grok),
            _ => None,
        }
    }

    pub fn path(self, operation: Operation, base: &str, id: &str) -> Option<url::Url> {
        if self == Self::Seedance {
            return operation.path(base, id);
        }
        let mut url = url::Url::parse(base).ok()?;
        {
            let mut segments = url.path_segments_mut().ok()?;
            segments.pop_if_empty().push("videos");
            match operation {
                Operation::JobCreate => segments.push("generations"),
                Operation::JobGet
                | Operation::JobArtifact
                | Operation::JobContent
                | Operation::JobRetain
                    if Operation::valid_job_id(id) =>
                {
                    segments.push(id)
                }
                _ => return None,
            };
        }
        Some(url)
    }

    pub fn grok_body(input: &Value, model: &str) -> Option<Value> {
        let root = input.as_object()?;
        if root.keys().any(|key| {
            !matches!(
                key.as_str(),
                "model" | "content" | "duration" | "aspect_ratio" | "resolution" | "stream"
            )
        }) {
            return None;
        }
        let [part] = input.get("content")?.as_array()?.as_slice() else {
            return None;
        };
        if part.get("type").and_then(Value::as_str) != Some("text") {
            return None;
        }
        let prompt = part.get("text")?.as_str()?;
        let mut output = json!({"model": model, "prompt": prompt});
        for name in ["duration", "aspect_ratio", "resolution"] {
            if let Some(value) = input.get(name).filter(|v| !v.is_null()) {
                let valid = match name {
                    "duration" => value.as_u64().is_some_and(|seconds| seconds > 0),
                    _ => value.as_str().is_some_and(|text| !text.is_empty()),
                };
                if !valid {
                    return None;
                }
                output[name] = value.clone();
            }
        }
        Some(output)
    }

    pub fn normalize_grok(
        operation: Operation,
        binding: &StoredResponse,
        value: &Value,
    ) -> Option<Value> {
        if operation == Operation::JobCreate {
            let id = value
                .get("request_id")?
                .as_str()
                .filter(|id| Operation::valid_job_id(id))?;
            return Some(json!({"id":id}));
        }
        if value
            .get("request_id")
            .is_some_and(|id| id.as_str() != Some(&binding.upstream_id))
        {
            return None;
        }
        let status = match value.get("status")?.as_str()? {
            "pending" => "running",
            "done"
                if value
                    .pointer("/video/respect_moderation")
                    .and_then(Value::as_bool)
                    == Some(false) =>
            {
                "failed"
            }
            "done" => "succeeded",
            "failed" => "failed",
            "expired" => "expired",
            _ => return None,
        };
        let mut response = json!({"id":binding.upstream_id,"status":status});
        if status == "succeeded" {
            response["content"] = json!({"video_url":value.pointer("/video/url")?.as_str()?});
        }
        Some(response)
    }
}

pub fn public_id(request_id: &str) -> String {
    format!("job_sluice_{}", request_id.replace('-', ""))
}

pub fn valid_public_id(id: &str) -> bool {
    id.strip_prefix("job_sluice_").is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    })
}

pub fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ()> {
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    let value = first.to_str().map_err(|_| ())?;
    if values.next().is_some()
        || value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~".contains(&byte))
    {
        return Err(());
    }
    Ok(Some(value.to_owned()))
}

pub fn digest(input: &Value) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(input.to_string()) {
        write!(&mut hex, "{byte:02x}").expect("format into String");
    }
    hex
}

pub fn local_status(job: &JobRecord) -> Value {
    let status = match job.state {
        JobState::Pending => "submission_unknown",
        JobState::Assigned => "submitted",
        JobState::Rejected => "rejected",
    };
    object(&job.binding, status)
}

pub fn object(binding: &StoredResponse, status: &str) -> Value {
    let request_id = binding
        .public_id
        .strip_prefix("job_sluice_")
        .and_then(|id| uuid::Uuid::parse_str(id).ok());
    json!({"id":binding.public_id,"model":binding.alias,"status":status,
        "submission_request_id":request_id.map(|id| id.to_string())})
}

type Error = (StatusCode, &'static str);

#[derive(Clone, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DownloadConfig {
    #[serde(default = "default_download_limit")]
    pub max_bytes: usize,
    pub egress: crate::egress::Config,
    pub retention: Option<crate::media_artifacts::RetentionConfig>,
    pub retention_s3: Option<crate::media_artifacts::s3::S3Config>,
}

fn default_download_limit() -> usize {
    128 * 1024 * 1024
}

impl DownloadConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=512 * 1024 * 1024).contains(&self.max_bytes) {
            return Err("media job artifact size limit out of range".into());
        }
        self.egress.validate()?;
        if self.retention.is_some() && self.retention_s3.is_some() {
            return Err("choose one media artifact retention backend".into());
        }
        if let Some(config) = &self.retention {
            config.validate()?;
        }
        if let Some(config) = &self.retention_s3 {
            config.validate()?;
        }
        Ok(())
    }
}

pub enum ArtifactRetention {
    Local(crate::media_artifacts::ArtifactVault),
    S3(Box<crate::media_artifacts::s3::S3Vault>),
}

impl ArtifactRetention {
    pub async fn lookup(
        &self,
        id: &str,
        limit: usize,
        deadline: Instant,
        with_body: bool,
    ) -> Result<Option<crate::media_artifacts::RetainedArtifact>, Error> {
        match self {
            Self::Local(vault) => vault.lookup(id, limit, deadline).await,
            Self::S3(vault) => vault.lookup(id, limit, deadline, with_body).await,
        }
    }

    pub async fn retain(
        &self,
        id: &str,
        response: reqwest::Response,
        mime: &'static str,
        limit: usize,
        deadline: Instant,
        lease: Option<&crate::response_context::ResourceLease>,
    ) -> Result<crate::media_artifacts::RetainedArtifact, Error> {
        match self {
            Self::Local(vault) => vault.retain(id, response, mime, limit, deadline).await,
            Self::S3(vault) => {
                vault
                    .retain(id, response, mime, limit, deadline, lease)
                    .await
            }
        }
    }
}

pub struct ArtifactDownloader {
    client: reqwest::Client,
    policy: crate::egress::Policy,
    pub max_bytes: usize,
    pub vault: Option<ArtifactRetention>,
}

impl ArtifactDownloader {
    pub fn new(config: &DownloadConfig) -> Result<Self, Box<dyn std::error::Error>> {
        config.validate()?;
        let policy = crate::egress::Policy::load(&config.egress)?;
        let client = policy
            .http(
                reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(5))
                    .retry(reqwest::retry::never()),
            )?
            .build()?;
        Ok(Self {
            client,
            policy,
            max_bytes: config.max_bytes,
            vault: match (&config.retention, &config.retention_s3) {
                (Some(local), _) => Some(ArtifactRetention::Local(
                    crate::media_artifacts::ArtifactVault::open(local)?,
                )),
                (None, Some(s3)) => Some(ArtifactRetention::S3(Box::new(
                    crate::media_artifacts::s3::S3Vault::open(s3)?,
                ))),
                (None, None) => None,
            },
        })
    }

    pub async fn fetch(
        &self,
        url: url::Url,
        deadline: Instant,
    ) -> Result<(reqwest::Response, &'static str), Error> {
        self.policy
            .check_url(&url)
            .map_err(|_| (StatusCode::BAD_GATEWAY, "job_artifact_blocked"))?;
        let response = timeout_at(deadline, self.client.get(url).send())
            .await
            .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, "job_artifact_timeout"))?
            .map_err(|_| (StatusCode::BAD_GATEWAY, "job_artifact_download_failed"))?;
        if response.status() != StatusCode::OK {
            return Err((StatusCode::BAD_GATEWAY, "job_artifact_download_failed"));
        }
        let mut types = response
            .headers()
            .get_all(axum::http::header::CONTENT_TYPE)
            .iter();
        let kind = types
            .next()
            .filter(|_| types.next().is_none())
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim)
            .and_then(|value| {
                ["video/mp4", "video/webm", "application/octet-stream"]
                    .into_iter()
                    .find(|allowed| value.eq_ignore_ascii_case(allowed))
            })
            .ok_or((StatusCode::BAD_GATEWAY, "invalid_job_artifact_content_type"))?;
        Ok((response, kind))
    }
}

fn job_status<'a>(binding: &StoredResponse, value: &'a Value) -> Result<&'a str, Error> {
    if value["id"].as_str() != Some(&binding.upstream_id) {
        return Err((StatusCode::BAD_GATEWAY, "unexpected_upstream_job"));
    }
    value["status"]
        .as_str()
        .ok_or((StatusCode::BAD_GATEWAY, "invalid_job_reply"))
}

pub fn artifact_url(binding: &StoredResponse, value: &Value) -> Result<url::Url, Error> {
    if job_status(binding, value)? != "succeeded" {
        return Err((StatusCode::CONFLICT, "job_artifact_not_ready"));
    }
    value
        .pointer("/content/video_url")
        .and_then(Value::as_str)
        .and_then(|input| url::Url::parse(input).ok())
        .filter(|url| {
            matches!(url.scheme(), "https" | "http")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
        })
        .ok_or((StatusCode::BAD_GATEWAY, "invalid_job_artifact"))
}

pub async fn reply(
    operation: Operation,
    binding: &StoredResponse,
    store: &JobStore,
    value: &Value,
    deadline: Instant,
) -> Result<(StatusCode, Value), Error> {
    if operation == Operation::JobCreate {
        let vendor_id = value["id"]
            .as_str()
            .ok_or((StatusCode::BAD_GATEWAY, "invalid_job_reply"))?;
        timeout_at(
            deadline,
            store.assign(&binding.caller, &binding.public_id, vendor_id),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "job_assignment_unconfirmed",
        ))?;
        return Ok((StatusCode::ACCEPTED, object(binding, "submitted")));
    }
    if operation == Operation::JobDelete {
        return Ok((StatusCode::ACCEPTED, object(binding, "deletion_accepted")));
    }
    if operation == Operation::JobArtifact {
        let parsed = artifact_url(binding, value)?;
        if parsed.scheme() != "https" {
            return Err((StatusCode::BAD_GATEWAY, "invalid_job_artifact"));
        }
        return Ok((
            StatusCode::OK,
            json!({"id":binding.public_id,"url":value["content"]["video_url"]}),
        ));
    }
    let status = job_status(binding, value)?;
    let mut result = object(binding, status);
    for field in ["created_at", "updated_at"] {
        if let Some(seconds) = value[field].as_u64() {
            result[field] = seconds.into();
        }
    }
    if status == "failed" {
        result["error"] = json!({"code":"upstream_job_failed"});
    }
    Ok((StatusCode::OK, result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grok_video_maps_text_and_checks_provider_path_without_exposing_filtered_artifacts() {
        let body = json!({"model":"public","content":[{"type":"text","text":"wave"}],"duration":5});
        assert_eq!(
            VideoProvider::grok_body(&body, "real"),
            Some(json!({
                "model":"real","prompt":"wave","duration":5
            }))
        );
        assert!(
            VideoProvider::Grok
                .path(
                    Operation::JobDelete,
                    "https://provider.example/v1",
                    "vendor-job"
                )
                .is_none()
        );
        assert_eq!(
            VideoProvider::Grok
                .path(
                    Operation::JobGet,
                    "https://provider.example/v1",
                    "vendor-job"
                )
                .unwrap()
                .path(),
            "/v1/videos/vendor-job"
        );
        let binding = StoredResponse {
            public_id: "public-job".into(),
            upstream_id: "vendor-job".into(),
            caller: "caller".into(),
            alias: "video".into(),
            upstream: "provider".into(),
            account: "account".into(),
            model: "real".into(),
            base_url: "https://provider.example/v1".into(),
        };
        let filtered = json!({"status":"done","video":{"url":"https://files.example/result","respect_moderation":false}});
        let reply = VideoProvider::normalize_grok(Operation::JobGet, &binding, &filtered).unwrap();
        assert_eq!(reply["status"], "failed");
        assert!(reply.get("content").is_none());
    }

    #[test]
    fn artifact_urls_require_matching_completed_jobs_and_a_valid_scheme() {
        let binding = StoredResponse {
            public_id: "local-job".into(),
            upstream_id: "vendor-job".into(),
            caller: "caller".into(),
            alias: "video".into(),
            upstream: "provider".into(),
            account: "account".into(),
            model: "remote-model".into(),
            base_url: "https://provider.example/v3".into(),
        };
        let mut response = json!({"id":"vendor-job","status":"succeeded","content":{
            "video_url":"https://files.example/video.mp4"
        }});
        assert!(artifact_url(&binding, &response).is_ok());
        response["id"] = json!("another-job");
        assert_eq!(
            artifact_url(&binding, &response).unwrap_err().1,
            "unexpected_upstream_job"
        );
        response["id"] = json!("vendor-job");
        response["status"] = json!("queued");
        assert_eq!(
            artifact_url(&binding, &response).unwrap_err().1,
            "job_artifact_not_ready"
        );
        response["status"] = json!("succeeded");
        response["content"]["video_url"] = json!("https://user@files.example/video.mp4");
        assert_eq!(
            artifact_url(&binding, &response).unwrap_err().1,
            "invalid_job_artifact"
        );
    }
}
