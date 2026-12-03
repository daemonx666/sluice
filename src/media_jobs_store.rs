use crate::{
    media_jobs::VideoProvider,
    response_store::StoredResponse,
    usage_store::{
        UsageConfig,
        database::{Connection, PgConnection, Queries, Row},
    },
};
use rusqlite::{ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::Deserialize;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

const MAX_TTL: u64 = 2_592_000;
fn default_ttl_secs() -> u64 {
    604_800
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct JobConfig {
    #[serde(default)]
    pub path: PathBuf,
    #[serde(default)]
    pub shared_postgres: bool,
    #[serde(default = "default_ttl_secs")]
    pub ttl_secs: u64,
    pub artifact_download: Option<crate::media_jobs::DownloadConfig>,
}
impl JobConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.shared_postgres {
            if !self.path.as_os_str().is_empty() {
                return Err("shared media jobs must not configure a local path".into());
            }
        } else if self.path.as_os_str().is_empty()
            || self
                .path
                .to_str()
                .is_some_and(|s| s.trim().is_empty() || s == ":memory:" || s.starts_with("file:"))
        {
            return Err("media jobs path must be a persistent file path".into());
        }
        if !(1..=MAX_TTL).contains(&self.ttl_secs) {
            return Err("media jobs ttl_secs out of range".into());
        }
        if let Some(config) = &self.artifact_download {
            config.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    Pending,
    Assigned,
    Rejected,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobRecord {
    pub binding: StoredResponse,
    pub state: JobState,
    pub digest: String,
    pub provider: VideoProvider,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobError {
    Conflict,
    Unavailable,
}
#[derive(Debug)]
pub enum JobClaim {
    New,
    Existing(Box<JobRecord>),
}

#[derive(Clone)]
pub struct JobStore {
    connection: Arc<Mutex<Connection>>,
    ttl_secs: u64,
    shared: bool,
}

fn row(row: &Row<'_>) -> rusqlite::Result<JobRecord> {
    let state: String = row.get(8)?;
    let state = match state.as_str() {
        "pending" => JobState::Pending,
        "assigned" => JobState::Assigned,
        "rejected" => JobState::Rejected,
        _ => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                8,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid job state",
                )),
            ));
        }
    };
    let binding = StoredResponse {
        public_id: row.get(0)?,
        upstream_id: row.get(1)?,
        caller: row.get(2)?,
        alias: row.get(3)?,
        upstream: row.get(4)?,
        account: row.get(5)?,
        model: row.get(6)?,
        base_url: row.get(7)?,
    };
    if (state == JobState::Assigned) != !binding.upstream_id.is_empty() {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            1,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid job binding",
            )),
        ));
    }
    let raw_provider: String = row.get(10)?;
    let provider = VideoProvider::from_storage(&raw_provider).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            10,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid job provider",
            )),
        )
    })?;
    Ok(JobRecord {
        binding,
        state,
        digest: row.get(9)?,
        provider,
    })
}
const SELECT: &str = "SELECT public_id,upstream_id,caller,alias,upstream,account,model,base_url,state,digest,provider FROM media_jobs";

impl JobStore {
    pub fn open(config: &JobConfig) -> Result<Self, String> {
        config.validate()?;
        if config.shared_postgres {
            return Err("shared media jobs require PostgreSQL usage store".into());
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut connection = rusqlite::Connection::open_with_flags(&config.path, flags)
            .map_err(|_| "failed to open media jobs store".to_string())?;
        connection
            .busy_timeout(Duration::from_secs(3))
            .map_err(|_| "failed to configure media jobs store".to_string())?;
        Self::migrate_sqlite(&mut connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(Connection::Sqlite(connection))),
            ttl_secs: config.ttl_secs,
            shared: false,
        })
    }

    pub(crate) fn migrate_sqlite(connection: &mut rusqlite::Connection) -> Result<(), String> {
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| "failed to lock media jobs store".to_string())?;
        let version: i64 = tx
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|_| "failed to read media jobs version".to_string())?;
        match version {
            0 => tx.execute_batch("CREATE TABLE media_jobs (
                public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL,
                caller TEXT NOT NULL, alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,
                model TEXT NOT NULL, base_url TEXT NOT NULL, state TEXT NOT NULL, digest TEXT NOT NULL,
                idempotency_key TEXT, expires_at INTEGER NOT NULL, UNIQUE(caller,idempotency_key)
            );
            CREATE INDEX media_jobs_expiry ON media_jobs(expires_at);
            PRAGMA user_version=1;").map_err(|_| "failed to migrate media jobs store".to_string())?,
            1 | 2 => { tx.prepare("SELECT public_id, upstream_id, caller, alias, upstream, account, model, base_url, state, digest, idempotency_key, expires_at FROM media_jobs LIMIT 0").map_err(|_| "not a media jobs database".to_string())?; },
            _ => return Err("unsupported media jobs version".into()),
        }
        if version <= 1 {
            tx.execute_batch("ALTER TABLE media_jobs ADD COLUMN provider TEXT NOT NULL DEFAULT 'seedance'; PRAGMA user_version=2;")
                .map_err(|_| "failed to migrate media jobs provider".to_string())?;
        }
        tx.prepare("SELECT provider FROM media_jobs LIMIT 0")
            .map_err(|_| "not a media jobs database".to_string())?;
        tx.commit()
            .map_err(|_| "failed to commit media jobs migration".to_string())?;
        Ok(())
    }

    pub(crate) fn postgres_schema() -> (&'static str, &'static str) {
        ("media_jobs", "CREATE TABLE IF NOT EXISTS media_jobs (
            public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL,
            caller TEXT NOT NULL, alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,
            model TEXT NOT NULL, base_url TEXT NOT NULL, state TEXT NOT NULL, digest TEXT NOT NULL,
            idempotency_key TEXT, expires_at BIGINT NOT NULL, provider TEXT NOT NULL DEFAULT 'seedance',
            UNIQUE(caller,idempotency_key)
        ); CREATE INDEX IF NOT EXISTS media_jobs_expiry ON media_jobs(expires_at);")
    }

    pub(crate) fn open_postgres(config: &JobConfig, usage: &UsageConfig) -> Result<Self, String> {
        config.validate()?;
        if !config.shared_postgres || !usage.postgres_enabled() {
            return Err("shared media jobs require PostgreSQL usage store".into());
        }
        let connection = PgConnection::open(usage)?;
        let (_, ddl) = Self::postgres_schema();
        connection.init_resource(ddl)?;
        let db = Connection::Postgres(Box::new(connection));
        Ok(Self {
            connection: Arc::new(Mutex::new(db)),
            ttl_secs: config.ttl_secs,
            shared: true,
        })
    }

    pub fn is_shared(&self) -> bool {
        self.shared
    }

    pub async fn find(&self, caller: &str, key: &str) -> Result<Option<JobRecord>, JobError> {
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let key = key.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| JobError::Unavailable)?;
            let now = conn.resource_now().map_err(|_| JobError::Unavailable)?;
            conn.query_row(
                &format!("{SELECT} WHERE caller=?1 AND idempotency_key=?2 AND expires_at>?3"),
                params![caller, key, now],
                row,
            )
            .optional()
            .map_err(|_| JobError::Unavailable)
        })
        .await
        .map_err(|_| JobError::Unavailable)?
    }

    pub async fn lookup(&self, caller: &str, id: &str) -> Result<Option<JobRecord>, JobError> {
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| JobError::Unavailable)?;
            let now = conn.resource_now().map_err(|_| JobError::Unavailable)?;
            conn.query_row(
                &format!("{SELECT} WHERE caller=?1 AND public_id=?2 AND expires_at>?3"),
                params![caller, id, now],
                row,
            )
            .optional()
            .map_err(|_| JobError::Unavailable)
        })
        .await
        .map_err(|_| JobError::Unavailable)?
    }

    pub async fn claim(
        &self,
        binding: StoredResponse,
        key: Option<String>,
        digest: String,
        provider: VideoProvider,
    ) -> Result<JobClaim, JobError> {
        if [
            &binding.public_id,
            &binding.caller,
            &binding.alias,
            &binding.upstream,
            &binding.account,
            &binding.model,
            &binding.base_url,
            &digest,
        ]
        .iter()
        .any(|s| s.is_empty())
            || !binding.upstream_id.is_empty()
            || key.as_ref().is_some_and(|s| s.is_empty())
        {
            return Err(JobError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        let ttl = self.ttl_secs;
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            let expiry = now.checked_add(i64::try_from(ttl).map_err(|_| JobError::Unavailable)?).ok_or(JobError::Unavailable)?;
            if let Some(key) = &key {
                let existing = tx.query_row(&format!("{SELECT} WHERE caller=?1 AND idempotency_key=?2 AND expires_at>?3"), params![binding.caller,key,now], row).optional().map_err(|_| JobError::Unavailable)?;
                if let Some(existing) = existing {
                    if existing.digest != digest { return Err(JobError::Conflict); }
                    return Ok(JobClaim::Existing(Box::new(existing)));
                }
                tx.execute("UPDATE media_jobs SET idempotency_key=NULL WHERE caller=?1 AND idempotency_key=?2 AND expires_at<=?3", params![binding.caller,key,now]).map_err(|_| JobError::Unavailable)?;
            }
            tx.execute("INSERT INTO media_jobs(public_id,upstream_id,caller,alias,upstream,account,model,base_url,state,digest,idempotency_key,expires_at,provider) VALUES (?1,'',?2,?3,?4,?5,?6,?7,'pending',?8,?9,?10,?11)", params![binding.public_id,binding.caller,binding.alias,binding.upstream,binding.account,binding.model,binding.base_url,digest,key,expiry,provider.as_str()]).map_err(|e| match e { rusqlite::Error::SqliteFailure(code, _) if code.code == ErrorCode::ConstraintViolation => JobError::Conflict, _ => JobError::Unavailable })?;
            tx.commit().map_err(|_| JobError::Unavailable)?;
            Ok(JobClaim::New)
        }).await.map_err(|_| JobError::Unavailable)?
    }

    pub async fn assign(&self, caller: &str, id: &str, upstream_id: &str) -> Result<(), JobError> {
        if upstream_id.is_empty() {
            return Err(JobError::Unavailable);
        }
        self.transition(caller, id, Some(upstream_id)).await
    }
    pub async fn reject(&self, caller: &str, id: &str) -> Result<(), JobError> {
        self.transition(caller, id, None).await
    }
    async fn transition(
        &self,
        caller: &str,
        id: &str,
        upstream_id: Option<&str>,
    ) -> Result<(), JobError> {
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let id = id.to_owned();
        let upstream_id = upstream_id.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            let existing = tx.query_row(&format!("{SELECT} WHERE caller=?1 AND public_id=?2 AND expires_at>?3"), params![caller,id,now], row).optional().map_err(|_| JobError::Unavailable)?.ok_or(JobError::Conflict)?;
            match (existing.state, upstream_id.as_deref()) {
                (JobState::Assigned, Some(upstream)) if existing.binding.upstream_id == upstream => return Ok(()),
                (JobState::Rejected, None) => return Ok(()),
                (JobState::Pending, _) => {},
                _ => return Err(JobError::Conflict),
            }
            let (state, upstream) = match upstream_id { Some(id) => ("assigned",id), None => ("rejected",String::new()) };
            let changed = tx.execute("UPDATE media_jobs SET state=?3,upstream_id=?4 WHERE caller=?1 AND public_id=?2 AND state='pending' AND expires_at>?5", params![caller,id,state,upstream,now]).map_err(|_| JobError::Unavailable)?;
            if changed != 1 { return Err(JobError::Conflict); }
            tx.commit().map_err(|_| JobError::Unavailable)
        }).await.map_err(|_| JobError::Unavailable)?
    }
}
