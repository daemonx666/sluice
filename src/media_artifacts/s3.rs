use super::{
    EXPIRED, Error, FAILURE, RetainedArtifact, RetainedBody, TIMEOUT, TOO_LARGE, mime_code,
    mime_value,
};
use crate::response_context::ResourceLease;
use crate::{
    credential::{AccountSpec, Credential},
    egress::{Config as EgressConfig, Policy},
};
use axum::http::{Method, StatusCode, header};
use serde::Deserialize;
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};
use url::{Host, Url};

const EXPIRY: &str = "x-amz-meta-sluice-expires-at";

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub ttl_secs: u64,
    pub credential: AccountSpec,
    pub egress: EgressConfig,
}

impl S3Config {
    fn endpoint(&self) -> Result<Url, String> {
        let url = Url::parse(&self.endpoint).map_err(|_| "invalid S3 artifact endpoint")?;
        let loopback = match url.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if (url.scheme() != "https" && !(url.scheme() == "http" && loopback))
            || (url.scheme() == "http" && self.egress.proxy_env.is_some())
            || url.path() != "/"
            || url.query().is_some()
        {
            return Err("invalid S3 artifact endpoint".into());
        }
        self.egress.check_url(&url)?;
        Ok(url)
    }

    pub fn validate(&self) -> Result<(), String> {
        self.endpoint()?;
        let bucket = self.bucket.as_bytes();
        if !(3..=63).contains(&bucket.len())
            || !bucket.first().is_some_and(u8::is_ascii_alphanumeric)
            || !bucket.last().is_some_and(u8::is_ascii_alphanumeric)
            || !bucket
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
            || self.prefix.len() > 256
            || self.prefix.split('/').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
            || !(1..=31_536_000).contains(&self.ttl_secs)
            || !self.credential.is_s3()
        {
            return Err("invalid S3 artifact retention configuration".into());
        }
        self.credential.validate(&|_| true)
    }
}

pub struct S3Vault {
    root: Url,
    client: reqwest::Client,
    credential: Credential,
    ttl_secs: u64,
    upload: Semaphore,
}

impl S3Vault {
    pub fn open(config: &S3Config) -> Result<Self, Box<dyn std::error::Error>> {
        config.validate()?;
        let mut root = config.endpoint()?;
        root.set_path(&format!("/{}/{}/", config.bucket, config.prefix));
        let client = Policy::load(&config.egress)?
            .http(
                reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(5))
                    .retry(reqwest::retry::never()),
            )?
            .build()?;
        Ok(Self {
            root,
            client,
            credential: config.credential.load(None)?,
            ttl_secs: config.ttl_secs,
            upload: Semaphore::new(1),
        })
    }

    fn request(&self, method: Method, id: &str) -> Result<reqwest::RequestBuilder, Error> {
        let id = super::artifact_name(id).ok_or(FAILURE)?;
        let url = self.root.join(id).map_err(|_| FAILURE)?;
        Ok(self.client.request(method, url))
    }

    async fn send(
        &self,
        builder: reqwest::RequestBuilder,
        deadline: Instant,
    ) -> Result<reqwest::Response, Error> {
        let mut req = builder.build().map_err(|_| FAILURE)?;
        timeout_at(deadline, self.credential.authorize_for(&mut req, None))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        timeout_at(deadline, self.client.execute(req))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)
    }

    pub async fn lookup(
        &self,
        id: &str,
        max_bytes: usize,
        deadline: Instant,
        with_body: bool,
    ) -> Result<Option<RetainedArtifact>, Error> {
        let method = if with_body { Method::GET } else { Method::HEAD };
        let response = self.send(self.request(method, id)?, deadline).await?;
        match response.status() {
            StatusCode::NOT_FOUND => return Ok(None),
            StatusCode::OK => {}
            _ => return Err(FAILURE),
        }
        let (mime, bytes, expires_at) = metadata(response.headers(), max_bytes)?;
        Ok(Some(RetainedArtifact {
            body: if with_body {
                RetainedBody::Object(response)
            } else {
                RetainedBody::Empty
            },
            mime,
            bytes,
            expires_at,
        }))
    }

    pub async fn retain(
        &self,
        id: &str,
        mut response: reqwest::Response,
        mime: &'static str,
        max_bytes: usize,
        deadline: Instant,
        lease: Option<&ResourceLease>,
    ) -> Result<RetainedArtifact, Error> {
        let _permit = timeout_at(deadline, self.upload.acquire())
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        let mut content = Vec::new();
        let expected = response.content_length();
        if expected.is_some_and(|len| len > max_bytes as u64) {
            return Err(TOO_LARGE);
        }
        if let Some(size) = expected {
            content
                .try_reserve_exact(size as usize)
                .map_err(|_| FAILURE)?;
        }
        while let Some(chunk) = timeout_at(deadline, response.chunk())
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| (StatusCode::BAD_GATEWAY, "job_artifact_download_failed"))?
        {
            let bytes = content.len().checked_add(chunk.len()).ok_or(TOO_LARGE)?;
            if bytes > max_bytes {
                return Err(TOO_LARGE);
            }
            if bytes > content.capacity() {
                let target = bytes
                    .max(content.capacity().saturating_mul(2))
                    .min(max_bytes);
                content
                    .try_reserve_exact(target - content.len())
                    .map_err(|_| FAILURE)?;
            }
            content.extend_from_slice(&chunk);
        }
        let bytes = content.len() as u64;
        if bytes == 0 || expected.is_some_and(|size| size != bytes) {
            return Err((StatusCode::BAD_GATEWAY, "job_artifact_download_failed"));
        }
        let expires_at = crate::auth::unix_seconds()
            .and_then(|now| now.checked_add(self.ttl_secs))
            .ok_or(FAILURE)?;
        let builder = self
            .request(Method::PUT, id)?
            .header(header::IF_NONE_MATCH, "*")
            .header(header::CONTENT_TYPE, mime)
            .header(header::CONTENT_LENGTH, bytes)
            .header(EXPIRY, expires_at)
            .body(content);
        confirm_lease(lease, deadline).await?;
        match self.send(builder, deadline).await?.status() {
            StatusCode::OK => Ok(RetainedArtifact {
                body: RetainedBody::Empty,
                mime,
                bytes,
                expires_at,
            }),
            StatusCode::PRECONDITION_FAILED => self
                .lookup(id, max_bytes, deadline, false)
                .await?
                .ok_or(FAILURE),
            StatusCode::CONFLICT => Err((StatusCode::CONFLICT, "job_artifact_publish_busy")),
            _ => Err(FAILURE),
        }
    }
}

pub(crate) async fn confirm_lease(
    lease: Option<&ResourceLease>,
    deadline: Instant,
) -> Result<(), Error> {
    if let Some(lease) = lease
        && !timeout_at(deadline, lease.confirm()).await.unwrap_or(false)
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "resource_lease_unavailable",
        ));
    }
    Ok(())
}

fn single(headers: &header::HeaderMap, name: &str) -> Result<String, Error> {
    let values = headers.get_all(name);
    let mut iter = values.iter();
    let value = iter.next().and_then(|v| v.to_str().ok()).ok_or(FAILURE)?;
    if iter.next().is_some() {
        return Err(FAILURE);
    }
    Ok(value.to_owned())
}

fn metadata(headers: &header::HeaderMap, limit: usize) -> Result<(&'static str, u64, u64), Error> {
    let expires_at = single(headers, EXPIRY)?
        .parse::<u64>()
        .map_err(|_| FAILURE)?;
    if expires_at <= crate::auth::unix_seconds().ok_or(FAILURE)? {
        return Err(EXPIRED);
    }
    let bytes = single(headers, header::CONTENT_LENGTH.as_str())?
        .parse::<u64>()
        .map_err(|_| FAILURE)?;
    if bytes > limit as u64 {
        return Err(TOO_LARGE);
    }
    if bytes == 0 || headers.contains_key(header::CONTENT_ENCODING) {
        return Err(FAILURE);
    }
    let mime = mime_code(&single(headers, header::CONTENT_TYPE.as_str())?)
        .and_then(mime_value)
        .ok_or(FAILURE)?;
    Ok((mime, bytes, expires_at))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_metadata_requires_size_mime_and_future_expiry() {
        let mut headers = header::HeaderMap::new();
        headers.insert(EXPIRY, header::HeaderValue::from(u64::MAX));
        headers.insert(
            header::CONTENT_LENGTH,
            header::HeaderValue::from_static("3"),
        );
        headers.insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("video/mp4"),
        );
        assert_eq!(metadata(&headers, 3), Ok(("video/mp4", 3, u64::MAX)));
        assert_eq!(metadata(&headers, 2), Err(TOO_LARGE));
        headers.append(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("video/webm"),
        );
        assert_eq!(metadata(&headers, 3), Err(FAILURE));
        headers.insert(EXPIRY, header::HeaderValue::from_static("0"));
        assert_eq!(metadata(&headers, 3), Err(EXPIRED));
    }
}
