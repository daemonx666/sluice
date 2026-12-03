use crate::{
    media_jobs_store::{JobRecord, JobState, JobStore},
    protocol::Operation,
    response_store::StoredResponse,
};
use axum::http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout_at};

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
    if value["id"].as_str() != Some(&binding.upstream_id) {
        return Err((StatusCode::BAD_GATEWAY, "unexpected_upstream_job"));
    }
    let status = value["status"]
        .as_str()
        .ok_or((StatusCode::BAD_GATEWAY, "invalid_job_reply"))?;
    if operation == Operation::JobArtifact {
        if status != "succeeded" {
            return Err((StatusCode::CONFLICT, "job_artifact_not_ready"));
        }
        let url = value
            .pointer("/content/video_url")
            .and_then(Value::as_str)
            .and_then(|url| {
                let parsed = url::Url::parse(url).ok()?;
                (parsed.scheme() == "https"
                    && parsed.host_str().is_some()
                    && parsed.username().is_empty()
                    && parsed.password().is_none())
                .then_some(url)
            })
            .ok_or((StatusCode::BAD_GATEWAY, "invalid_job_artifact"))?;
        return Ok((StatusCode::OK, json!({"id":binding.public_id,"url":url})));
    }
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
