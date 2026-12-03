use crate::usage_store::{
    UsageConfig,
    database::{Connection, PgConnection, Queries, Row},
};
use rusqlite::{ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) const LEASE_SECONDS: i64 = 360;
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS deployment_jobs (
    id TEXT PRIMARY KEY NOT NULL,
    actor TEXT NOT NULL,
    target TEXT NOT NULL,
    model TEXT NOT NULL,
    action TEXT NOT NULL,
    idempotency_hash TEXT NOT NULL,
    target_fingerprint TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    started_at BIGINT,
    finished_at BIGINT,
    UNIQUE(actor,target,idempotency_hash)
);
CREATE UNIQUE INDEX IF NOT EXISTS deployment_jobs_active_target_model ON deployment_jobs(target,model) WHERE state IN ('queued','running','unknown');
CREATE INDEX IF NOT EXISTS deployment_jobs_queue ON deployment_jobs(state,created_at,id);
CREATE INDEX IF NOT EXISTS deployment_jobs_running ON deployment_jobs(state,started_at);";
const SELECT: &str = "SELECT id,actor,target,model,action,target_fingerprint,state,created_at,started_at,finished_at FROM deployment_jobs";

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct JobConfig {
    #[serde(default)]
    pub path: PathBuf,
    #[serde(default)]
    pub shared_postgres: bool,
}

impl JobConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.shared_postgres {
            if !self.path.as_os_str().is_empty() {
                return Err("shared deployment jobs must not configure a local path".into());
            }
        } else if self.path.as_os_str().is_empty()
            || self
                .path
                .to_str()
                .is_some_and(|s| s.trim().is_empty() || s == ":memory:" || s.starts_with("file:"))
        {
            return Err("deployment jobs require a persistent SQLite path".into());
        }
        Ok(())
    }
}

pub struct NewJob {
    pub actor: String,
    pub target: String,
    pub model: String,
    pub action: String,
    pub idempotency_key: String,
    pub target_fingerprint: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Job {
    pub id: String,
    pub actor: String,
    pub target: String,
    pub model: String,
    pub action: String,
    #[serde(skip)]
    pub target_fingerprint: String,
    pub state: String,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobError {
    Conflict,
    Unavailable,
}

#[derive(Clone)]
pub struct JobStore {
    connection: Arc<Mutex<Connection>>,
}

fn valid_text(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit && !value.chars().any(char::is_control)
}

fn row(row: &Row<'_>) -> rusqlite::Result<Job> {
    let record = Job {
        id: row.get(0)?,
        actor: row.get(1)?,
        target: row.get(2)?,
        model: row.get(3)?,
        action: row.get(4)?,
        target_fingerprint: row.get(5)?,
        state: row.get(6)?,
        created_at: row.get(7)?,
        started_at: row.get(8)?,
        finished_at: row.get(9)?,
    };
    let valid_id = record.id.strip_prefix("deployment_job_").is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    });
    let timestamps_valid = match record.state.as_str() {
        "queued" => record.started_at.is_none() && record.finished_at.is_none(),
        "running" => record.started_at.is_some() && record.finished_at.is_none(),
        "succeeded" | "failed" | "unknown" => {
            record.started_at.is_some() && record.finished_at.is_some()
        }
        _ => false,
    };
    if !valid_id
        || !valid_text(&record.actor, 256)
        || !valid_text(&record.target, 256)
        || !valid_text(&record.model, 256)
        || !valid_text(&record.target_fingerprint, 256)
        || !matches!(record.action.as_str(), "pull" | "load" | "unload")
        || record.created_at <= 0
        || !timestamps_valid
        || record.started_at.is_some_and(|n| n < record.created_at)
        || record
            .finished_at
            .is_some_and(|n| n < record.started_at.unwrap_or(0))
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(record)
}

fn conflict(error: rusqlite::Error) -> JobError {
    match error {
        rusqlite::Error::SqliteFailure(code, _) if code.code == ErrorCode::ConstraintViolation => {
            JobError::Conflict
        }
        _ => JobError::Unavailable,
    }
}

fn expire_running(tx: &impl Queries, now: i64) -> Result<(), JobError> {
    let deadline = now
        .checked_sub(LEASE_SECONDS)
        .ok_or(JobError::Unavailable)?;
    tx.execute(
        "UPDATE deployment_jobs SET state='unknown',finished_at=?1 WHERE state='running' AND started_at<=?2",
        params![now, deadline],
    )
    .map_err(|_| JobError::Unavailable)?;
    Ok(())
}

impl JobStore {
    pub fn open(config: &JobConfig, usage: Option<&UsageConfig>) -> Result<Self, String> {
        config.validate()?;
        let connection = if config.shared_postgres {
            let usage = usage
                .filter(|config| config.postgres_enabled())
                .ok_or("shared deployment jobs require PostgreSQL usage store")?;
            let pg = PgConnection::open(usage)?;
            pg.init_resource(SCHEMA)?;
            Connection::Postgres(Box::new(pg))
        } else {
            let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX;
            let mut db = rusqlite::Connection::open_with_flags(&config.path, flags)
                .map_err(|_| "failed to open deployment jobs store")?;
            db.busy_timeout(Duration::from_secs(3))
                .map_err(|_| "failed to configure deployment jobs store")?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| "failed to lock deployment jobs store")?;
            let version: i64 = tx
                .pragma_query_value(None, "user_version", |r| r.get(0))
                .map_err(|_| "failed to read deployment jobs version")?;
            match version {
                0 => {
                    tx.execute_batch(SCHEMA)
                        .map_err(|_| "failed to create deployment jobs store")?;
                    tx.pragma_update(None, "user_version", 1)
                        .map_err(|_| "failed to set deployment jobs version")?;
                }
                1 => {}
                _ => return Err("unsupported deployment jobs version".into()),
            }
            tx.prepare(&format!("{SELECT} LIMIT 0"))
                .map_err(|_| "not a deployment jobs database")?;
            tx.commit()
                .map_err(|_| "failed to commit deployment jobs migration")?;
            Connection::Sqlite(db)
        };
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    pub async fn enqueue(&self, input: NewJob) -> Result<Job, JobError> {
        if !valid_text(&input.actor, 256)
            || !valid_text(&input.target, 256)
            || !valid_text(&input.model, 256)
            || !valid_text(&input.idempotency_key, 256)
            || !valid_text(&input.target_fingerprint, 256)
            || !matches!(input.action.as_str(), "pull" | "load" | "unload")
        {
            return Err(JobError::Conflict);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            expire_running(&tx, now)?;
            let mut digest = String::with_capacity(64);
            for byte in Sha256::digest(input.idempotency_key.as_bytes()) {
                use std::fmt::Write as _;
                write!(&mut digest, "{byte:02x}").expect("format into String");
            }
            let existing = tx.query_row(
                &format!("{SELECT} WHERE actor=?1 AND target=?2 AND idempotency_hash=?3"),
                params![input.actor, input.target, digest], row,
            ).optional().map_err(|_| JobError::Unavailable)?;
            if let Some(job) = existing {
                if job.model != input.model || job.action != input.action
                    || job.target_fingerprint != input.target_fingerprint
                {
                    return Err(JobError::Conflict);
                }
                tx.commit().map_err(|_| JobError::Unavailable)?;
                return Ok(job);
            }
            let id = format!("deployment_job_{}", uuid::Uuid::new_v4().simple());
            tx.execute(
                "INSERT INTO deployment_jobs (id,actor,target,model,action,idempotency_hash,target_fingerprint,state,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7,'queued',?8)",
                params![id,input.actor,input.target,input.model,input.action,digest,input.target_fingerprint,now],
            ).map_err(conflict)?;
            let job = tx.query_row(&format!("{SELECT} WHERE id=?1"), params![id], row)
                .map_err(|_| JobError::Unavailable)?;
            tx.commit().map_err(|_| JobError::Unavailable)?;
            Ok(job)
        }).await.map_err(|_| JobError::Unavailable)?
    }

    pub async fn lookup(&self, id: &str) -> Result<Option<Job>, JobError> {
        let connection = Arc::clone(&self.connection);
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            expire_running(&tx, now)?;
            let job = tx
                .query_row(&format!("{SELECT} WHERE id=?1"), params![id], row)
                .optional()
                .map_err(|_| JobError::Unavailable)?;
            tx.commit().map_err(|_| JobError::Unavailable)?;
            Ok(job)
        })
        .await
        .map_err(|_| JobError::Unavailable)?
    }

    pub async fn claim(&self) -> Result<Option<Job>, JobError> {
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            expire_running(&tx, now)?;
            let queued = tx.query_row(
                &format!("{SELECT} WHERE state='queued' ORDER BY created_at,id LIMIT 1"),
                params![], row,
            ).optional().map_err(|_| JobError::Unavailable)?;
            let Some(job) = queued else {
                tx.commit().map_err(|_| JobError::Unavailable)?;
                return Ok(None);
            };
            let count = tx.execute(
                "UPDATE deployment_jobs SET state='running',started_at=?2 WHERE id=?1 AND state='queued'",
                params![job.id, now],
            ).map_err(|_| JobError::Unavailable)?;
            if count != 1 { return Err(JobError::Conflict); }
            let job = tx.query_row(&format!("{SELECT} WHERE id=?1"), params![job.id], row)
                .map_err(|_| JobError::Unavailable)?;
            tx.commit().map_err(|_| JobError::Unavailable)?;
            Ok(Some(job))
        }).await.map_err(|_| JobError::Unavailable)?
    }

    pub async fn finish(&self, id: &str, state: &str) -> Result<(), JobError> {
        if !matches!(state, "succeeded" | "failed" | "unknown") {
            return Err(JobError::Conflict);
        }
        let connection = Arc::clone(&self.connection);
        let id = id.to_owned();
        let state = state.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            expire_running(&tx, now)?;
            let changed = tx.execute(
                "UPDATE deployment_jobs SET state=?2,finished_at=?3 WHERE id=?1 AND state='running'",
                params![id, state, now],
            ).map_err(|_| JobError::Unavailable)?;
            if changed != 1 { return Err(JobError::Conflict); }
            tx.commit().map_err(|_| JobError::Unavailable)?;
            Ok(())
        }).await.map_err(|_| JobError::Unavailable)?
    }

    pub async fn resolve(&self, id: &str, state: &str) -> Result<Option<Job>, JobError> {
        if !matches!(state, "succeeded" | "failed") {
            return Err(JobError::Conflict);
        }
        let connection = Arc::clone(&self.connection);
        let id = id.to_owned();
        let state = state.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| JobError::Unavailable)?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| JobError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| JobError::Unavailable)?;
            expire_running(&tx, now)?;
            let current = tx.query_row(&format!("{SELECT} WHERE id=?1"), params![id], row)
                .optional().map_err(|_| JobError::Unavailable)?;
            let Some(job) = current else {
                tx.commit().map_err(|_| JobError::Unavailable)?;
                return Ok(None);
            };
            if job.state != "unknown" {
                return Err(JobError::Conflict);
            }
            let changed = tx.execute(
                "UPDATE deployment_jobs SET state=?2,finished_at=?3 WHERE id=?1 AND state='unknown'",
                params![id, state, now],
            ).map_err(|_| JobError::Unavailable)?;
            if changed != 1 {
                return Err(JobError::Conflict);
            }
            let job = tx.query_row(&format!("{SELECT} WHERE id=?1"), params![id], row)
                .map_err(|_| JobError::Unavailable)?;
            tx.commit().map_err(|_| JobError::Unavailable)?;
            Ok(Some(job))
        }).await.map_err(|_| JobError::Unavailable)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_paths_and_persistent_job_shapes() {
        assert!(
            JobConfig {
                path: PathBuf::from(":memory:"),
                shared_postgres: false
            }
            .validate()
            .is_err()
        );
        assert!(
            JobConfig {
                path: PathBuf::new(),
                shared_postgres: true
            }
            .validate()
            .is_ok()
        );
        assert!(!valid_text("bad\nkey", 32));
    }
    #[tokio::test]
    async fn enqueue_replays_and_serializes_active_targets() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let store = JobStore {
            connection: Arc::new(Mutex::new(Connection::Sqlite(db))),
        };
        let input = |key: &str, action: &str| NewJob {
            actor: "operator".into(),
            target: "local".into(),
            model: "model".into(),
            action: action.into(),
            idempotency_key: key.into(),
            target_fingerprint: "fingerprint".into(),
        };
        let created = store.enqueue(input("one", "pull")).await.unwrap();
        assert_eq!(store.enqueue(input("one", "pull")).await.unwrap(), created);
        assert_eq!(
            store.enqueue(input("one", "load")).await,
            Err(JobError::Conflict)
        );
        assert_eq!(
            store.enqueue(input("two", "load")).await,
            Err(JobError::Conflict)
        );
        let running = store.claim().await.unwrap().unwrap();
        assert_eq!(running.id, created.id);
        assert_eq!(running.state, "running");
        assert!(store.claim().await.unwrap().is_none());
        store.finish(&created.id, "succeeded").await.unwrap();
        assert_eq!(
            store.lookup(&created.id).await.unwrap().unwrap().state,
            "succeeded"
        );
        assert_eq!(
            store.finish(&created.id, "failed").await,
            Err(JobError::Conflict)
        );
        let next = store.enqueue(input("two", "load")).await.unwrap();
        assert_eq!(next.state, "queued");
        assert_eq!(
            store.resolve(&next.id, "succeeded").await,
            Err(JobError::Conflict)
        );
        assert_eq!(store.resolve("absent", "succeeded").await.unwrap(), None);
        store.claim().await.unwrap().unwrap();
        store.finish(&next.id, "unknown").await.unwrap();
        assert_eq!(
            store.enqueue(input("three", "pull")).await,
            Err(JobError::Conflict)
        );
        assert_eq!(
            store.resolve(&next.id, "queued").await,
            Err(JobError::Conflict)
        );
        let resolved = store.resolve(&next.id, "failed").await.unwrap().unwrap();
        assert_eq!(resolved.state, "failed");
        assert!(resolved.finished_at.is_some());
        assert_eq!(
            store.resolve(&next.id, "succeeded").await,
            Err(JobError::Conflict)
        );
        assert_eq!(
            store.enqueue(input("three", "pull")).await.unwrap().state,
            "queued"
        );
        let public = serde_json::to_string(&created).unwrap();
        assert!(!public.contains("fingerprint"));
        assert!(!public.contains("one"));
    }
}
