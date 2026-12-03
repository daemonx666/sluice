use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, params};
use serde::Deserialize;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const MAX_TTL_SECS: u64 = 2_592_000;
const CLEANUP_BATCH: i64 = 100;

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ResponseStoreConfig {
    pub path: PathBuf,
    #[serde(default = "default_ttl_secs")]
    pub ttl_secs: u64,
}

fn default_ttl_secs() -> u64 {
    86_400
}

impl ResponseStoreConfig {
    pub fn validate(&self) -> Result<(), String> {
        let path = self.path.as_os_str();
        if path.is_empty()
            || path
                .to_str()
                .is_some_and(|s| s.trim().is_empty() || s == ":memory:" || s.starts_with("file:"))
        {
            return Err("response store path must be a persistent file path".into());
        }
        if !(1..=MAX_TTL_SECS).contains(&self.ttl_secs) {
            return Err("response store ttl_secs must be between 1 and 2592000".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredResponse {
    pub public_id: String,
    pub upstream_id: String,
    pub caller: String,
    pub alias: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub base_url: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreError {
    Conflict,
    Unavailable,
}

#[derive(Clone)]
pub struct ResponseStore {
    connection: Arc<Mutex<Connection>>,
    ttl_secs: u64,
}

fn now() -> Result<i64, StoreError> {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| StoreError::Unavailable)?
        .as_secs();
    i64::try_from(seconds).map_err(|_| StoreError::Unavailable)
}

impl ResponseStore {
    pub fn open(config: &ResponseStoreConfig) -> Result<Self, String> {
        config.validate()?;
        // URI filenames are disabled so configuration cannot select an in-memory database.
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut connection = Connection::open_with_flags(&config.path, flags)
            .map_err(|_| "failed to open response store".to_string())?;
        connection
            .busy_timeout(Duration::from_secs(3))
            .map_err(|_| "failed to configure response store".to_string())?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| "failed to lock response store for migration".to_string())?;
        let version: i64 = tx
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(|_| "failed to read response store version".to_string())?;
        match version {
            0 => tx
                .execute_batch(
                    "CREATE TABLE responses (
                    public_id TEXT PRIMARY KEY NOT NULL,
                    upstream_id TEXT NOT NULL,
                    caller TEXT NOT NULL,
                    alias TEXT NOT NULL,
                    upstream TEXT NOT NULL,
                    account TEXT NOT NULL,
                    model TEXT NOT NULL,
                    base_url TEXT NOT NULL,
                    expires_at INTEGER NOT NULL
                );
                CREATE INDEX responses_expires_at ON responses(expires_at);
                PRAGMA user_version = 1;",
                )
                .map_err(|_| "failed to migrate response store".to_string())?,
            1 => {}
            _ => return Err("unsupported response store version".into()),
        }
        tx.commit()
            .map_err(|_| "failed to commit response store migration".to_string())?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            ttl_secs: config.ttl_secs,
        })
    }

    pub async fn insert(&self, record: StoredResponse) -> Result<(), StoreError> {
        if [
            &record.public_id,
            &record.upstream_id,
            &record.caller,
            &record.alias,
            &record.upstream,
            &record.account,
            &record.model,
            &record.base_url,
        ]
        .iter()
        .any(|v| v.is_empty())
        {
            return Err(StoreError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        let ttl = self.ttl_secs;
        tokio::task::spawn_blocking(move || {
            let now = now()?;
            let expires_at = now.checked_add(ttl as i64).ok_or(StoreError::Unavailable)?;
            let mut connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            let tx = connection.transaction().map_err(|_| StoreError::Unavailable)?;
            tx.execute(
                "INSERT INTO responses (public_id, upstream_id, caller, alias, upstream, account, model, base_url, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![record.public_id, record.upstream_id, record.caller, record.alias,
                    record.upstream, record.account, record.model, record.base_url, expires_at],
            ).map_err(|error| match error {
                rusqlite::Error::SqliteFailure(code, _) if code.code == ErrorCode::ConstraintViolation => StoreError::Conflict,
                _ => StoreError::Unavailable,
            })?;
            tx.execute(
                "DELETE FROM responses WHERE public_id IN
                 (SELECT public_id FROM responses WHERE expires_at <= ?1 ORDER BY expires_at LIMIT ?2)",
                params![now, CLEANUP_BATCH],
            ).map_err(|_| StoreError::Unavailable)?;
            tx.commit().map_err(|_| StoreError::Unavailable)
        }).await.map_err(|_| StoreError::Unavailable)?
    }

    pub async fn lookup(
        &self,
        caller: &str,
        public_id: &str,
    ) -> Result<Option<StoredResponse>, StoreError> {
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let public_id = public_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let now = now()?;
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            connection.query_row(
                "SELECT public_id, upstream_id, caller, alias, upstream, account, model, base_url
                 FROM responses WHERE caller = ?1 AND public_id = ?2 AND expires_at > ?3",
                params![caller, public_id, now],
                |row| Ok(StoredResponse {
                    public_id: row.get(0)?, upstream_id: row.get(1)?, caller: row.get(2)?,
                    alias: row.get(3)?, upstream: row.get(4)?, account: row.get(5)?,
                    model: row.get(6)?, base_url: row.get(7)?,
                }),
            ).optional().map_err(|_| StoreError::Unavailable)
        })
        .await
        .map_err(|_| StoreError::Unavailable)?
    }

    pub async fn remove(&self, caller: &str, public_id: &str) -> Result<(), StoreError> {
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let public_id = public_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            connection
                .execute(
                    "DELETE FROM responses WHERE caller = ?1 AND public_id = ?2",
                    params![caller, public_id],
                )
                .map(|_| ())
                .map_err(|_| StoreError::Unavailable)
        })
        .await
        .map_err(|_| StoreError::Unavailable)?
    }
}
