use super::AccountSpec;
use serde::Deserialize;
use std::io::Read;

const MAX_INPUT_BYTES: u64 = 65_536;
const MAX_TOKEN_BYTES: usize = 16_384;

#[derive(Deserialize)]
struct DelegatedToken {
    client_id: String,
    refresh_token: String,
}

pub(crate) fn import(spec: &AccountSpec, input: impl Read) -> Result<(), String> {
    let AccountSpec::Structured(options) = spec else {
        return Err("an OAuth account with a refresh token file is required".into());
    };
    let target = options
        .refresh_token_file
        .as_deref()
        .filter(|_| options.kind.as_deref() == Some("oauth"))
        .ok_or("an OAuth account with a refresh token file is required")?;
    let mut bytes = Vec::new();
    input
        .take(MAX_INPUT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "could not read OAuth authorization")?;
    if bytes.len() as u64 > MAX_INPUT_BYTES {
        return Err("OAuth authorization exceeds the input limit".into());
    }
    let token = parse(&bytes, options.client_id.as_deref())?;
    install(std::path::Path::new(target), &token)
}

fn parse(input: &[u8], client_id: Option<&str>) -> Result<String, String> {
    let credential: DelegatedToken =
        serde_json::from_slice(input).map_err(|_| "invalid OAuth authorization document")?;
    if client_id != Some(credential.client_id.as_str())
        || !valid_refresh_token(&credential.refresh_token)
    {
        return Err("invalid OAuth authorization document".into());
    }
    Ok(credential.refresh_token)
}

pub(super) fn valid_refresh_token(token: &str) -> bool {
    token.len() <= MAX_TOKEN_BYTES && super::bearer_valid(token)
}

#[cfg(unix)]
pub(super) fn install(target: &std::path::Path, token: &str) -> Result<(), String> {
    use std::{
        fs,
        io::{ErrorKind, Write},
        os::unix::fs::OpenOptionsExt,
    };

    let directory = target.parent().ok_or("invalid OAuth token file path")?;
    let temporary = directory.join(format!(".sluice-import-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .map_err(|_| "could not create private OAuth token file")?;
    let installed = (|| {
        file.write_all(token.as_bytes())
            .and_then(|_| file.sync_all())
            .map_err(|_| "could not save private OAuth token file")?;
        fs::hard_link(&temporary, target).map_err(|error| {
            if error.kind() == ErrorKind::AlreadyExists {
                "OAuth token file already exists"
            } else {
                "could not install OAuth token file"
            }
        })
    })();
    drop(file);
    let removed = fs::remove_file(&temporary);
    installed?;
    removed.map_err(|_| "OAuth token installed but temporary file cleanup failed")?;
    fs::File::open(directory)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| "could not sync OAuth token file directory".to_owned())
}

#[cfg(not(unix))]
pub(super) fn install(_: &std::path::Path, _: &str) -> Result<(), String> {
    Err("OAuth token file import requires Unix".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delegate_import_requires_the_configured_client_and_a_nonempty_token() {
        let good = br#"{"client_id":"registered","refresh_token":"mock-refresh","access_token":"ignored"}"#;
        assert_eq!(parse(good, Some("registered")).unwrap(), "mock-refresh");
        assert!(parse(good, Some("wrong")).is_err());
        assert!(
            parse(
                br#"{"client_id":"registered","refresh_token":"a\nb"}"#,
                Some("registered")
            )
            .is_err()
        );
        assert!(
            parse(
                br#"{"client_id":"registered","refresh_token":""}"#,
                Some("registered")
            )
            .is_err()
        );
    }
}
