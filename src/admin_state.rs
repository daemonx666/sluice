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
    CatalogCapacity,
    RestartRequired,
}

#[derive(Serialize)]
pub struct Preview {
    pub revision: String,
    pub restart_required: bool,
    pub can_stage: bool,
}

#[derive(Serialize)]
pub struct RevisionStatus {
    pub revision: String,
    pub active_revision: String,
    pub pending: bool,
    pub file_cluster_revision: Option<String>,
}

#[derive(PartialEq, Eq)]
enum InstallMode {
    Apply,
    Stage,
    RollbackWithStage,
}

pub struct AdminState {
    path: PathBuf,
    active_revision: Mutex<String>,
}

pub(crate) fn revision(source: &[u8]) -> String {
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
    pub fn new(path: PathBuf, source: &str) -> Self {
        Self {
            path,
            active_revision: Mutex::new(revision(source.as_bytes())),
        }
    }

    fn backup_path(&self) -> PathBuf {
        let mut name = self.path.file_name().unwrap_or_default().to_os_string();
        name.push(".sluice-admin-rollback");
        self.path.with_file_name(name)
    }

    pub fn status(&self, cluster_enabled: bool) -> Result<RevisionStatus, AdminError> {
        let active_revision = self
            .active_revision
            .lock()
            .map_err(|_| AdminError::Unavailable)?;
        let source = read(&self.path)?;
        let desired = revision(&source);
        let file_cluster_revision = if cluster_enabled {
            std::str::from_utf8(&source).ok().and_then(|source| {
                crate::parse_config(source).ok()?;
                crate::cluster::revision(source).ok()
            })
        } else {
            None
        };
        Ok(RevisionStatus {
            pending: desired != *active_revision,
            revision: desired,
            active_revision: active_revision.clone(),
            file_cluster_revision,
        })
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
        let current = g.catalog();
        let restart_required = !current.config.same_outside_accounts_and_catalog(&config);
        let can_stage =
            restart_required && current.config.same_outside_accounts_and_models(&config);
        Ok((
            config,
            Preview {
                revision: revision(source.as_bytes()),
                restart_required,
                can_stage,
            },
        ))
    }

    pub fn preview(
        &self,
        g: &Gateway,
        expected: &str,
        source: &str,
    ) -> Result<Preview, AdminError> {
        let _guard = self
            .active_revision
            .lock()
            .map_err(|_| AdminError::Unavailable)?;
        self.checked(expected)?;
        let (config, preview) = self.parse(g, source)?;
        if !preview.restart_required || preview.can_stage {
            g.routing
                .prepare_accounts(&config)
                .map_err(|_| AdminError::Invalid)?;
        }
        Ok(preview)
    }

    fn commit(
        &self,
        g: &Gateway,
        expected: &str,
        source: &str,
        mode: InstallMode,
        active_revision: &mut String,
    ) -> Result<Preview, AdminError> {
        let _catalog_guard = g
            .catalog_publish_lock
            .lock()
            .map_err(|_| AdminError::Unavailable)?;
        let previous = self.checked(expected)?;
        let (config, preview) = self.parse(g, source)?;
        if mode == InstallMode::Stage && !preview.restart_required {
            return Err(AdminError::Invalid);
        }
        if preview.restart_required && (!preview.can_stage || mode == InstallMode::Apply) {
            return Err(AdminError::RestartRequired);
        }
        let prepared = g
            .routing
            .prepare_accounts(&config)
            .map_err(|_| AdminError::Invalid)?;
        let catalog = if preview.restart_required {
            None
        } else {
            Some(
                g.prepare_catalog(config, preview.revision.clone())
                    .map_err(|_| AdminError::CatalogCapacity)?,
            )
        };
        // Recheck after loading secrets to catch external changes during validation.
        self.checked(expected)?;
        let mut installed = previous == source.as_bytes();
        let result = if installed {
            Ok(())
        } else {
            atomic_write(&self.backup_path(), &previous, &mut false)?;
            self.checked(expected)?;
            atomic_write(&self.path, source.as_bytes(), &mut installed)
        };
        if installed && !preview.restart_required {
            g.routing
                .apply_accounts(prepared.revision(preview.revision.clone()));
            g.publish_catalog(catalog.expect("prepared catalog"));
            active_revision.clone_from(&preview.revision);
            if let Some(cluster) = &g.cluster {
                cluster.applied(source);
            }
        }
        result?;
        Ok(preview)
    }

    pub fn apply(
        &self,
        g: &Gateway,
        expected: &str,
        source: &str,
        stage: bool,
    ) -> Result<Preview, AdminError> {
        let mut active = self
            .active_revision
            .lock()
            .map_err(|_| AdminError::Unavailable)?;
        let mode = if stage {
            InstallMode::Stage
        } else {
            InstallMode::Apply
        };
        self.commit(g, expected, source, mode, &mut active)
    }

    pub fn rollback(
        &self,
        g: &Gateway,
        expected: &str,
        allow_stage: bool,
    ) -> Result<Preview, AdminError> {
        let mut active = self
            .active_revision
            .lock()
            .map_err(|_| AdminError::Unavailable)?;
        let previous = read(&self.backup_path())?;
        let source = std::str::from_utf8(&previous).map_err(|_| AdminError::Invalid)?;
        let mode = if allow_stage {
            InstallMode::RollbackWithStage
        } else {
            InstallMode::Apply
        };
        self.commit(g, expected, source, mode, &mut active)
    }

    pub fn reload(&self, g: &Gateway) -> Result<(), String> {
        let mut active = self
            .active_revision
            .lock()
            .map_err(|_| "admin lock unavailable".to_string())?;
        let _catalog_guard = g
            .catalog_publish_lock
            .lock()
            .map_err(|_| "catalog lock unavailable".to_string())?;
        let source = read(&self.path).map_err(|_| "could not read config".to_string())?;
        let source =
            std::str::from_utf8(&source).map_err(|_| "invalid config encoding".to_string())?;
        let config = crate::parse_config(source)?;
        if !g
            .catalog()
            .config
            .same_outside_accounts_and_catalog(&config)
        {
            return Err("non-account configuration changed; restart required".into());
        }
        let next_revision = revision(source.as_bytes());
        let prepared = g
            .routing
            .prepare_accounts(&config)?
            .revision(next_revision.clone());
        let catalog = g.prepare_catalog(config, next_revision.clone())?;
        g.routing.apply_accounts(prepared);
        g.publish_catalog(catalog);
        *active = next_revision;
        if let Some(cluster) = &g.cluster {
            cluster.applied(source);
        }
        Ok(())
    }
}
