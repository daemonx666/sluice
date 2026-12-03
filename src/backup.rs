use crate::config::Config;
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fmt::Write as _,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const FILES: &[&str] = &[
    "usage.sqlite",
    "responses.sqlite",
    "gemini-cache.sqlite",
    "media-jobs.sqlite",
    "deployment-jobs.sqlite",
];
const MAX_MANIFEST: u64 = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    created_at: u64,
    files: Vec<Entry>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    name: String,
    size_bytes: u64,
    sha256: String,
}

fn regular(path: &Path) -> Result<(), String> {
    if !fs::symlink_metadata(path)
        .map_err(|_| "cannot access backup file")?
        .file_type()
        .is_file()
    {
        return Err("invalid backup file".into());
    }
    Ok(())
}
fn no_sidecars(path: &Path) -> Result<(), String> {
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    let mut shm = path.as_os_str().to_os_string();
    shm.push("-shm");
    let mut journal = path.as_os_str().to_os_string();
    journal.push("-journal");
    for sidecar in [wal, shm, journal] {
        match fs::symlink_metadata(sidecar) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err("unexpected SQLite sidecar".into()),
        }
    }
    Ok(())
}
fn read_only(path: &Path) -> Result<Connection, String> {
    regular(path)?;
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| "cannot open database".to_string())?;
    conn.busy_timeout(Duration::from_secs(1))
        .map_err(|_| "cannot configure database".to_string())?;
    Ok(conn)
}
fn check(conn: &Connection) -> Result<(), String> {
    let mut stmt = conn
        .prepare("PRAGMA quick_check")
        .map_err(|_| "database integrity check failed".to_string())?;
    let mut rows = stmt
        .query([])
        .map_err(|_| "database integrity check failed".to_string())?;
    let first: String = rows
        .next()
        .map_err(|_| "database integrity check failed".to_string())?
        .ok_or("database integrity check failed")?
        .get(0)
        .map_err(|_| "database integrity check failed".to_string())?;
    if first != "ok"
        || rows
            .next()
            .map_err(|_| "database integrity check failed".to_string())?
            .is_some()
    {
        return Err("database integrity check failed".into());
    }
    Ok(())
}
fn create_file(path: &Path) -> Result<File, String> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .map_err(|_| "cannot create backup file".into())
}
fn create_dir(path: &Path) -> Result<(), String> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(path)
        .map_err(|_| "destination must be a new directory".into())
}
fn digest(path: &Path) -> Result<(u64, String), String> {
    regular(path)?;
    let mut file = File::open(path).map_err(|_| "cannot read backup file")?;
    let mut hash = Sha256::new();
    let mut length = 0u64;
    let mut buffer = [0u8; 65536];
    loop {
        let n = file
            .read(&mut buffer)
            .map_err(|_| "cannot read backup file")?;
        if n == 0 {
            break;
        }
        length = length
            .checked_add(n as u64)
            .ok_or("backup file too large")?;
        hash.update(&buffer[..n]);
    }
    let mut sum = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut sum, "{byte:02x}").expect("format hash");
    }
    Ok((length, sum))
}
fn snapshot(source: &Path, destination: &Path) -> Result<(), String> {
    let source = read_only(source)?;
    let file = create_file(destination)?;
    drop(file);
    let mut dest = Connection::open_with_flags(
        destination,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| "cannot open backup database")?;
    dest.busy_timeout(Duration::from_secs(1))
        .map_err(|_| "cannot configure backup database")?;
    {
        let backup = Backup::new(&source, &mut dest).map_err(|_| "cannot start SQLite backup")?;
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if Instant::now() >= deadline {
                return Err("SQLite backup timed out".into());
            }
            match backup.step(128).map_err(|_| "SQLite backup failed")? {
                StepResult::Done => break,
                StepResult::More => {}
                StepResult::Busy | StepResult::Locked => {
                    std::thread::sleep(Duration::from_millis(25))
                }
                _ => return Err("SQLite backup failed".into()),
            }
        }
    }
    // A snapshot must remain standalone when an operator opens it read-only.
    let mode: String = dest
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .map_err(|_| "cannot finalize backup journal mode")?;
    if !mode.eq_ignore_ascii_case("delete") {
        return Err("cannot finalize backup journal mode".into());
    }
    check(&dest)?;
    drop(dest);
    File::open(destination)
        .and_then(|f| f.sync_all())
        .map_err(|_| "cannot sync backup database".into())
}
fn manifest_file(destination: &Path, manifest: &Manifest) -> Result<(), String> {
    let bytes = serde_json::to_vec(manifest).map_err(|_| "cannot encode backup manifest")?;
    if bytes.len() as u64 > MAX_MANIFEST {
        return Err("invalid backup manifest".into());
    }
    let tmp = destination.join(format!(".manifest-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = create_file(&tmp)?;
    file.write_all(&bytes)
        .and_then(|_| file.sync_all())
        .map_err(|_| "cannot write backup manifest")?;
    fs::rename(tmp, destination.join("manifest.json"))
        .map_err(|_| "cannot finalize backup manifest")?;
    File::open(destination)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| "cannot sync backup directory".into())
}

pub fn backup(config: &Config, destination: &Path) -> Result<usize, String> {
    if config
        .usage
        .as_ref()
        .is_some_and(crate::usage_store::UsageConfig::postgres_enabled)
    {
        return Err("PostgreSQL usage requires PostgreSQL backup tooling".into());
    }
    backup_sqlite(config, destination, false)
}

pub fn backup_resources(config: &Config, destination: &Path) -> Result<usize, String> {
    backup_sqlite(config, destination, true)
}

fn backup_sqlite(
    config: &Config,
    destination: &Path,
    resources_only: bool,
) -> Result<usize, String> {
    let sources = [
        (
            "usage.sqlite",
            config
                .usage
                .as_ref()
                .filter(|_| !resources_only)
                .map(|v| v.path.as_path()),
        ),
        (
            "responses.sqlite",
            config
                .response_store
                .as_ref()
                .filter(|v| !v.shared_postgres)
                .map(|v| v.path.as_path()),
        ),
        (
            "gemini-cache.sqlite",
            config
                .gemini_cache
                .as_ref()
                .filter(|v| !v.shared_postgres)
                .map(|v| v.path.as_path()),
        ),
        (
            "media-jobs.sqlite",
            config
                .media_jobs
                .as_ref()
                .filter(|v| !v.shared_postgres)
                .map(|v| v.path.as_path()),
        ),
        (
            "deployment-jobs.sqlite",
            config
                .deployment_jobs
                .as_ref()
                .filter(|v| !resources_only && !v.shared_postgres)
                .map(|v| v.path.as_path()),
        ),
    ];
    if resources_only && sources.iter().all(|(_, path)| path.is_none()) {
        return Err("no local SQLite resource databases to back up".into());
    }
    for (_, source) in &sources {
        if let Some(path) = source {
            regular(path)?;
        }
    }
    let created_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "invalid system time")?
        .as_secs();
    create_dir(destination)?;
    let mut manifest = Manifest {
        version: 1,
        created_at,
        files: Vec::new(),
    };
    for (name, source) in sources {
        if let Some(source) = source {
            let target = destination.join(name);
            snapshot(source, &target)?;
            let (length, sha256) = digest(&target)?;
            manifest.files.push(Entry {
                name: name.into(),
                size_bytes: length,
                sha256,
            });
        }
    }
    manifest_file(destination, &manifest)?;
    Ok(manifest.files.len())
}

pub fn restore(source: &Path, destination: &Path) -> Result<usize, String> {
    if !fs::symlink_metadata(source)
        .map_err(|_| "cannot access backup directory")?
        .file_type()
        .is_dir()
    {
        return Err("invalid backup directory".into());
    }
    for entry in fs::read_dir(source).map_err(|_| "cannot access backup directory")? {
        if entry
            .map_err(|_| "cannot access backup directory")?
            .file_type()
            .map_err(|_| "cannot access backup directory")?
            .is_symlink()
        {
            return Err("invalid backup directory".into());
        }
    }
    let path = source.join("manifest.json");
    regular(&path)?;
    let mut file = File::open(path).map_err(|_| "cannot read backup manifest")?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(MAX_MANIFEST + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read backup manifest")?;
    if bytes.len() as u64 > MAX_MANIFEST {
        return Err("invalid backup manifest".into());
    }
    let manifest: Manifest =
        serde_json::from_slice(&bytes).map_err(|_| "invalid backup manifest")?;
    if manifest.version != 1 || manifest.files.len() > FILES.len() {
        return Err("invalid backup manifest".into());
    }
    let mut names = HashSet::new();
    for entry in &manifest.files {
        if !FILES.contains(&entry.name.as_str())
            || !names.insert(&entry.name)
            || entry.sha256.len() != 64
            || !entry
                .sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err("invalid backup manifest".into());
        }
        let path = source.join(&entry.name);
        no_sidecars(&path)?;
        let (length, sha) = digest(&path)?;
        if length != entry.size_bytes || sha != entry.sha256 {
            return Err("backup checksum mismatch".into());
        }
        check(&read_only(&path)?)?;
    }
    create_dir(destination)?;
    for entry in &manifest.files {
        let from = source.join(&entry.name);
        regular(&from)?;
        no_sidecars(&from)?;
        let input = File::open(from).map_err(|_| "cannot read backup file")?;
        let target = destination.join(&entry.name);
        let mut output = create_file(&target)?;
        let max = entry
            .size_bytes
            .checked_add(1)
            .ok_or("invalid backup manifest")?;
        let copied = std::io::copy(&mut input.take(max), &mut output)
            .map_err(|_| "cannot restore backup file")?;
        if copied != entry.size_bytes {
            return Err("backup checksum mismatch".into());
        }
        output.sync_all().map_err(|_| "cannot sync restored file")?;
        let (length, sha) = digest(&target)?;
        if length != entry.size_bytes || sha != entry.sha256 {
            return Err("backup checksum mismatch".into());
        }
        check(&read_only(&target)?)?;
    }
    manifest_file(destination, &manifest)?;
    Ok(manifest.files.len())
}
