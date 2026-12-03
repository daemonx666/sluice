pub mod s3;

use axum::http::StatusCode;
use serde::Deserialize;
use std::{
    io,
    path::{Path, PathBuf},
};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom},
    time::{Instant, timeout_at},
};

const HEADER_LEN: usize = 32;
const MAGIC: &[u8; 8] = b"SLUICEV1";
type Error = (StatusCode, &'static str);
const FAILURE: Error = (
    StatusCode::SERVICE_UNAVAILABLE,
    "artifact_storage_unavailable",
);
const TIMEOUT: Error = (StatusCode::GATEWAY_TIMEOUT, "job_artifact_timeout");
const EXPIRED: Error = (StatusCode::GONE, "job_artifact_expired");
const TOO_LARGE: Error = (StatusCode::BAD_GATEWAY, "job_artifact_too_large");

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    pub directory: PathBuf,
    pub ttl_secs: u64,
}
impl RetentionConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.directory.as_os_str().is_empty() || !(1..=31_536_000).contains(&self.ttl_secs) {
            return Err("invalid media artifact retention configuration".into());
        }
        Ok(())
    }
}
pub struct ArtifactVault {
    directory: PathBuf,
    ttl_secs: u64,
}
pub enum RetainedBody {
    File(File),
    Object(reqwest::Response),
    Empty,
}
pub struct RetainedArtifact {
    pub body: RetainedBody,
    pub mime: &'static str,
    pub bytes: u64,
    pub expires_at: u64,
}
fn artifact_name(id: &str) -> Option<&str> {
    crate::media_jobs::valid_public_id(id).then_some(id)
}

fn publish(directory: PathBuf, temporary: PathBuf, target: PathBuf) -> Result<(), Error> {
    let directory = std::fs::File::open(directory).map_err(|_| FAILURE)?;
    // Cooperating publishers serialize the existence check and atomic move.
    directory.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => (StatusCode::CONFLICT, "job_artifact_publish_busy"),
        std::fs::TryLockError::Error(_) => FAILURE,
    })?;
    match std::fs::symlink_metadata(&target) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            std::fs::rename(temporary, target).map_err(|_| FAILURE)?;
            directory.sync_all().map_err(|_| FAILURE)
        }
        Err(_) => Err(FAILURE),
    }
}
fn mime_code(mime: &str) -> Option<u8> {
    match mime {
        "video/mp4" => Some(1),
        "video/webm" => Some(2),
        "application/octet-stream" => Some(3),
        _ => None,
    }
}
fn mime_value(code: u8) -> Option<&'static str> {
    match code {
        1 => Some("video/mp4"),
        2 => Some("video/webm"),
        3 => Some("application/octet-stream"),
        _ => None,
    }
}
#[cfg(unix)]
fn secure_directory(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_dir() && m.permissions().mode() & 0o077 == 0 => Ok(()),
        Ok(_) => Err("artifact directory must be private".into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let mut b = std::fs::DirBuilder::new();
            b.mode(0o700);
            match b.create(path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    secure_directory(path)
                }
                Err(_) => Err("cannot create artifact directory".into()),
            }
        }
        Err(_) => Err("cannot access artifact directory".into()),
    }
}
#[cfg(not(unix))]
fn secure_directory(_path: &Path) -> Result<(), String> {
    Err("artifact retention requires Unix".into())
}
impl ArtifactVault {
    pub fn open(config: &RetentionConfig) -> Result<Self, String> {
        config.validate()?;
        secure_directory(&config.directory)?;
        Ok(Self {
            directory: std::fs::canonicalize(&config.directory)
                .map_err(|_| "cannot resolve artifact directory")?,
            ttl_secs: config.ttl_secs,
        })
    }
    pub async fn lookup(
        &self,
        id: &str,
        max_bytes: usize,
        deadline: Instant,
    ) -> Result<Option<RetainedArtifact>, Error> {
        let name = artifact_name(id).ok_or(FAILURE)?;
        let path = self.directory.join(name);
        match timeout_at(deadline, tokio::fs::symlink_metadata(&path))
            .await
            .map_err(|_| TIMEOUT)?
        {
            Ok(meta) if meta.is_file() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            _ => return Err(FAILURE),
        }
        let mut file = match timeout_at(deadline, File::open(path))
            .await
            .map_err(|_| TIMEOUT)?
        {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(FAILURE),
        };
        let meta = timeout_at(deadline, file.metadata())
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        if !meta.is_file() {
            return Err(FAILURE);
        }
        let mut header = [0u8; HEADER_LEN];
        timeout_at(deadline, file.read_exact(&mut header))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        if &header[..8] != MAGIC || header[25..].iter().any(|&b| b != 0) {
            return Err(FAILURE);
        }
        let expires_at = u64::from_be_bytes(header[8..16].try_into().map_err(|_| FAILURE)?);
        let bytes = u64::from_be_bytes(header[16..24].try_into().map_err(|_| FAILURE)?);
        let mime = mime_value(header[24]).ok_or(FAILURE)?;
        if expires_at <= crate::auth::unix_seconds().ok_or(FAILURE)? {
            return Err(EXPIRED);
        }
        if bytes > max_bytes as u64 {
            return Err(TOO_LARGE);
        }
        if bytes == 0 || meta.len() != bytes.checked_add(HEADER_LEN as u64).ok_or(FAILURE)? {
            return Err(FAILURE);
        }
        Ok(Some(RetainedArtifact {
            body: RetainedBody::File(file),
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
    ) -> Result<RetainedArtifact, Error> {
        let name = artifact_name(id).ok_or(FAILURE)?;
        let code = mime_code(mime).ok_or(FAILURE)?;
        if let Some(file) = self.lookup(id, max_bytes, deadline).await? {
            return Ok(file);
        }
        if response
            .content_length()
            .is_some_and(|len| len > max_bytes as u64)
        {
            return Err(TOO_LARGE);
        }
        let temporary = self
            .directory
            .join(format!(".tmp-{}", uuid::Uuid::new_v4()));
        let mut options = OpenOptions::new();
        options.write(true).read(true).create_new(true);
        #[cfg(unix)]
        {
            options.mode(0o600);
        }
        let mut file = timeout_at(deadline, options.open(&temporary))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        let mut header = [0u8; HEADER_LEN];
        header[..8].copy_from_slice(MAGIC);
        header[24] = code;
        timeout_at(deadline, file.write_all(&header))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        let mut bytes = 0u64;
        loop {
            let chunk = timeout_at(deadline, response.chunk())
                .await
                .map_err(|_| TIMEOUT)?
                .map_err(|_| (StatusCode::BAD_GATEWAY, "job_artifact_download_failed"))?;
            let Some(chunk) = chunk else {
                break;
            };
            bytes = bytes.checked_add(chunk.len() as u64).ok_or(TOO_LARGE)?;
            if bytes > max_bytes as u64 {
                return Err(TOO_LARGE);
            }
            timeout_at(deadline, file.write_all(&chunk))
                .await
                .map_err(|_| TIMEOUT)?
                .map_err(|_| FAILURE)?;
        }
        if bytes == 0 {
            return Err((StatusCode::BAD_GATEWAY, "job_artifact_download_failed"));
        }
        let expires_at = crate::auth::unix_seconds()
            .and_then(|now| now.checked_add(self.ttl_secs))
            .ok_or(FAILURE)?;
        header[8..16].copy_from_slice(&expires_at.to_be_bytes());
        header[16..24].copy_from_slice(&bytes.to_be_bytes());
        timeout_at(deadline, file.seek(SeekFrom::Start(0)))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        timeout_at(deadline, file.write_all(&header))
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        timeout_at(deadline, file.sync_all())
            .await
            .map_err(|_| TIMEOUT)?
            .map_err(|_| FAILURE)?;
        drop(file);
        let target = self.directory.join(name);
        let directory = self.directory.clone();
        timeout_at(
            deadline,
            tokio::task::spawn_blocking(move || publish(directory, temporary, target)),
        )
        .await
        .map_err(|_| TIMEOUT)?
        .map_err(|_| FAILURE)??;
        self.lookup(id, max_bytes, deadline).await?.ok_or(FAILURE)
    }
}
