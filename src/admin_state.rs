use crate::gateway::Gateway;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

const MAX_CONFIG: usize = 1024 * 1024;

#[derive(Debug)]
pub enum AdminError {
    Invalid,
    Conflict,
    Unavailable,
    RestartRequired,
}

#[derive(Serialize)]
pub struct Preview {
    pub revision: String,
    pub restart_required: bool,
}

pub struct AdminState {
    path: PathBuf,
    lock: Mutex<()>,
}

fn revision(source: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut hash = String::with_capacity(64);
    for byte in Sha256::digest(source) {
        write!(&mut hash, "{byte:02x}").expect("format into String");
    }
    hash
}

fn read(path: &Path) -> Result<Vec<u8>, AdminError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| AdminError::Unavailable)?;
    if !metadata.file_type().is_file() || metadata.len() > MAX_CONFIG as u64 {
        return Err(AdminError::Unavailable);
    }
    let mut source = Vec::new();
    fs::File::open(path)
        .map_err(|_| AdminError::Unavailable)?
        .take((MAX_CONFIG + 1) as u64)
        .read_to_end(&mut source)
        .map_err(|_| AdminError::Unavailable)?;
    if source.len() > MAX_CONFIG {
        return Err(AdminError::Unavailable);
    }
    Ok(source)
}

fn atomic_write(path: &Path, content: &[u8], renamed: &mut bool) -> Result<(), AdminError> {
    if let Ok(metadata) = fs::symlink_metadata(path)
        && !metadata.file_type().is_file()
    {
        return Err(AdminError::Unavailable);
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let temp = parent.join(format!(".sluice-admin-{}.tmp", uuid::Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp).map_err(|_| AdminError::Unavailable)?;
    file.write_all(content)
        .and_then(|_| file.sync_all())
        .map_err(|_| AdminError::Unavailable)?;
    fs::rename(&temp, path).map_err(|_| AdminError::Unavailable)?;
    *renamed = true;
    fs::File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| AdminError::Unavailable)?;
    Ok(())
}

impl AdminState {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            lock: Mutex::new(()),
        }
    }

    fn backup_path(&self) -> PathBuf {
        let mut name = self.path.file_name().unwrap_or_default().to_os_string();
        name.push(".sluice-admin-rollback");
        self.path.with_file_name(name)
    }

    pub fn revision(&self) -> Result<String, AdminError> {
        let _guard = self.lock.lock().map_err(|_| AdminError::Unavailable)?;
        Ok(revision(&read(&self.path)?))
    }

    fn checked(&self, expected: &str) -> Result<Vec<u8>, AdminError> {
        let current = read(&self.path)?;
        if revision(&current) != expected {
            return Err(AdminError::Conflict);
        }
        Ok(current)
    }

    fn parse(
        &self,
        g: &Gateway,
        source: &str,
    ) -> Result<(crate::config::Config, Preview), AdminError> {
        if source.len() > MAX_CONFIG {
            return Err(AdminError::Invalid);
        }
        let config = crate::parse_config(source).map_err(|_| AdminError::Invalid)?;
        let restart_required = !g.config.same_non_account_config(&config);
        Ok((
            config,
            Preview {
                revision: revision(source.as_bytes()),
                restart_required,
            },
        ))
    }

    pub fn preview(
        &self,
        g: &Gateway,
        expected: &str,
        source: &str,
    ) -> Result<Preview, AdminError> {
        let _guard = self.lock.lock().map_err(|_| AdminError::Unavailable)?;
        self.checked(expected)?;
        let (config, preview) = self.parse(g, source)?;
        if !preview.restart_required {
            g.routing
                .prepare_accounts(&config)
                .map_err(|_| AdminError::Invalid)?;
        }
        Ok(preview)
    }

    fn commit(&self, g: &Gateway, expected: &str, source: &str) -> Result<Preview, AdminError> {
        let previous = self.checked(expected)?;
        let (config, preview) = self.parse(g, source)?;
        if preview.restart_required {
            return Err(AdminError::RestartRequired);
        }
        let prepared = g
            .routing
            .prepare_accounts(&config)
            .map_err(|_| AdminError::Invalid)?;
        // Recheck after loading secrets to catch external changes during validation.
        self.checked(expected)?;
        if previous == source.as_bytes() {
            g.routing.apply_accounts(prepared);
            if let Some(cluster) = &g.cluster {
                cluster.applied(source);
            }
            return Ok(preview);
        }
        atomic_write(&self.backup_path(), &previous, &mut false)?;
        self.checked(expected)?;
        let mut renamed = false;
        let result = atomic_write(&self.path, source.as_bytes(), &mut renamed);
        if renamed {
            g.routing.apply_accounts(prepared);
            if let Some(cluster) = &g.cluster {
                cluster.applied(source);
            }
        }
        result?;
        Ok(preview)
    }

    pub fn apply(&self, g: &Gateway, expected: &str, source: &str) -> Result<Preview, AdminError> {
        let _guard = self.lock.lock().map_err(|_| AdminError::Unavailable)?;
        self.commit(g, expected, source)
    }

    pub fn rollback(&self, g: &Gateway, expected: &str) -> Result<Preview, AdminError> {
        let _guard = self.lock.lock().map_err(|_| AdminError::Unavailable)?;
        let previous = read(&self.backup_path())?;
        let source = std::str::from_utf8(&previous).map_err(|_| AdminError::Invalid)?;
        self.commit(g, expected, source)
    }

    pub fn reload(&self, g: &Gateway) -> Result<(), String> {
        let _guard = self
            .lock
            .lock()
            .map_err(|_| "admin lock unavailable".to_string())?;
        let source = read(&self.path).map_err(|_| "could not read config".to_string())?;
        let source =
            std::str::from_utf8(&source).map_err(|_| "invalid config encoding".to_string())?;
        let config = crate::parse_config(source)?;
        if !g.config.same_non_account_config(&config) {
            return Err("non-account configuration changed; restart required".into());
        }
        g.routing.reload_accounts(&config)?;
        if let Some(cluster) = &g.cluster {
            cluster.applied(source);
        }
        Ok(())
    }
}
