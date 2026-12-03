use crate::usage_store::{
    UsageConfig,
    database::{Connection, PgConnection, Queries},
};
use rusqlite::{
    Connection as SqliteConnection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior,
    params,
};
use serde::Deserialize;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

const MAX_TTL_SECS: u64 = 2_592_000;
const CLEANUP_BATCH: i64 = 100;

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ResponseStoreConfig {
    #[serde(default)]
    pub path: PathBuf,
    #[serde(default)]
    pub shared_postgres: bool,
    #[serde(default = "default_ttl_secs")]
    pub ttl_secs: u64,
}

fn default_ttl_secs() -> u64 {
    86_400
}

impl ResponseStoreConfig {
    pub fn validate(&self) -> Result<(), String> {
        let path = self.path.as_os_str();
        if (self.shared_postgres && !path.is_empty())
            || (!self.shared_postgres
                && (path.is_empty()
                    || path.to_str().is_some_and(|s| {
                        s.trim().is_empty() || s == ":memory:" || s.starts_with("file:")
                    })))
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResourceKind {
    Responses,
    Gemini,
}

#[derive(Clone)]
pub struct ResponseStore {
    connection: Arc<Mutex<Connection>>,
    ttl_secs: u64,
    table: &'static str,
    shared: bool,
}

impl ResponseStore {
    pub fn open(config: &ResponseStoreConfig) -> Result<Self, String> {
        config.validate()?;
        if config.shared_postgres {
            return Err("shared response store requires PostgreSQL".into());
        }
        // URI filenames are disabled so configuration cannot select an in-memory database.
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut connection = SqliteConnection::open_with_flags(&config.path, flags)
            .map_err(|_| "failed to open response store".to_string())?;
        connection
            .busy_timeout(Duration::from_secs(3))
            .map_err(|_| "failed to configure response store".to_string())?;
        Self::migrate_sqlite(&mut connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(Connection::Sqlite(connection))),
            ttl_secs: config.ttl_secs,
            table: "responses",
            shared: false,
        })
    }

    pub(crate) fn migrate_sqlite(connection: &mut rusqlite::Connection) -> Result<(), String> {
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
            1 | 2 => {}
            _ => return Err("unsupported response store version".into()),
        }
        if version <= 1 {
            tx.execute_batch(
                "ALTER TABLE responses ADD COLUMN metadata_json TEXT; PRAGMA user_version=2;",
            )
            .map_err(|_| "failed to migrate response store".to_string())?;
        }
        tx.commit()
            .map_err(|_| "failed to commit response store migration".to_string())?;
        Ok(())
    }

    pub(crate) fn postgres_schema(kind: ResourceKind) -> (&'static str, &'static str) {
        match kind {
            ResourceKind::Responses => (
                "sluice_responses",
                "CREATE TABLE IF NOT EXISTS sluice_responses (public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL, caller TEXT NOT NULL, alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL, model TEXT NOT NULL, base_url TEXT NOT NULL, expires_at BIGINT NOT NULL, metadata_json TEXT); CREATE INDEX IF NOT EXISTS sluice_responses_expires_at ON sluice_responses(expires_at)",
            ),
            ResourceKind::Gemini => (
                "sluice_gemini_caches",
                "CREATE TABLE IF NOT EXISTS sluice_gemini_caches (public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL, caller TEXT NOT NULL, alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL, model TEXT NOT NULL, base_url TEXT NOT NULL, expires_at BIGINT NOT NULL, metadata_json TEXT); CREATE INDEX IF NOT EXISTS sluice_gemini_caches_expires_at ON sluice_gemini_caches(expires_at)",
            ),
        }
    }

    pub(crate) fn open_postgres(
        config: &ResponseStoreConfig,
        usage: &UsageConfig,
        kind: ResourceKind,
    ) -> Result<Self, String> {
        config.validate()?;
        if !config.shared_postgres {
            return Err("shared response store is not enabled".into());
        }
        let (table, ddl) = Self::postgres_schema(kind);
        let pg = PgConnection::open(usage)?;
        pg.init_resource(ddl)?;
        let connection = Connection::Postgres(Box::new(pg));
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            ttl_secs: config.ttl_secs,
            table,
            shared: true,
        })
    }

    pub fn is_shared(&self) -> bool {
        self.shared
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
        let table = self.table;
        tokio::task::spawn_blocking(move || {
            let mut connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| StoreError::Unavailable)?;
            let now = tx.resource_now().map_err(|_| StoreError::Unavailable)?;
            let expires_at = now.checked_add(ttl as i64).ok_or(StoreError::Unavailable)?;
            tx.execute(
                &format!("INSERT INTO {table} (public_id, upstream_id, caller, alias, upstream, account, model, base_url, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"),
                params![record.public_id, record.upstream_id, record.caller, record.alias,
                    record.upstream, record.account, record.model, record.base_url, expires_at],
            ).map_err(|error| match error {
                rusqlite::Error::SqliteFailure(code, _) if code.code == ErrorCode::ConstraintViolation => StoreError::Conflict,
                _ => StoreError::Unavailable,
            })?;
            tx.execute(
                &format!("DELETE FROM {table} WHERE public_id IN
                 (SELECT public_id FROM {table} WHERE expires_at <= ?1 ORDER BY expires_at LIMIT ?2)"),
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
        let table = self.table;
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            let now = connection.resource_now().map_err(|_| StoreError::Unavailable)?;
            connection.query_row(
                &format!("SELECT public_id, upstream_id, caller, alias, upstream, account, model, base_url
                 FROM {table} WHERE caller = ?1 AND public_id = ?2 AND expires_at > ?3"),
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
        let table = self.table;
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            connection
                .execute(
                    &format!("DELETE FROM {table} WHERE caller = ?1 AND public_id = ?2"),
                    params![caller, public_id],
                )
                .map(|_| ())
                .map_err(|_| StoreError::Unavailable)
        })
        .await
        .map_err(|_| StoreError::Unavailable)?
    }

    pub async fn insert_resource(
        &self,
        record: StoredResponse,
        metadata: serde_json::Value,
        provider_expires_at: i64,
    ) -> Result<(), StoreError> {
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
        let metadata = encode_metadata(&metadata)?;
        let connection = Arc::clone(&self.connection);
        let ttl = self.ttl_secs;
        let table = self.table;
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            let now = connection.resource_now().map_err(|_| StoreError::Unavailable)?;
            let expiry = now.checked_add(ttl as i64).ok_or(StoreError::Unavailable)?.min(provider_expires_at);
            if expiry <= now { return Err(StoreError::Conflict); }
            connection.execute(&format!("INSERT INTO {table} (public_id, upstream_id, caller, alias, upstream, account, model, base_url, expires_at, metadata_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)"),
                params![record.public_id,record.upstream_id,record.caller,record.alias,record.upstream,record.account,record.model,record.base_url,expiry,metadata])
                .map_err(|error| match error { rusqlite::Error::SqliteFailure(code, _) if code.code == ErrorCode::ConstraintViolation => StoreError::Conflict, _ => StoreError::Unavailable })?;
            Ok(())
        }).await.map_err(|_| StoreError::Unavailable)?
    }

    pub async fn update_resource(
        &self,
        caller: &str,
        id: &str,
        metadata: serde_json::Value,
        provider_expires_at: i64,
    ) -> Result<(), StoreError> {
        let metadata = encode_metadata(&metadata)?;
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let id = id.to_owned();
        let ttl = self.ttl_secs;
        let table = self.table;
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            let now = connection.resource_now().map_err(|_| StoreError::Unavailable)?;
            let expiry = now.checked_add(ttl as i64).ok_or(StoreError::Unavailable)?.min(provider_expires_at);
            if expiry <= now { return Err(StoreError::Conflict); }
            let changed = connection.execute(&format!("UPDATE {table} SET metadata_json=?3, expires_at=?4 WHERE caller=?1 AND public_id=?2 AND metadata_json IS NOT NULL AND expires_at>?5"), params![caller,id,metadata,expiry,now]).map_err(|_| StoreError::Unavailable)?;
            if changed != 1 { return Err(StoreError::Conflict); }
            Ok(())
        }).await.map_err(|_| StoreError::Unavailable)?
    }

    pub async fn list_resources(
        &self,
        caller: &str,
        after: Option<String>,
        limit: usize,
    ) -> Result<Vec<(StoredResponse, serde_json::Value)>, StoreError> {
        if !(1..=1000).contains(&limit) {
            return Err(StoreError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let table = self.table;
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| StoreError::Unavailable)?;
            let now = connection.resource_now().map_err(|_| StoreError::Unavailable)?;
            let mut stmt = connection.prepare(&format!("SELECT public_id, upstream_id, caller, alias, upstream, account, model, base_url, metadata_json FROM {table} WHERE caller=?1 AND metadata_json IS NOT NULL AND expires_at>?2 AND (CAST(?3 AS TEXT) IS NULL OR public_id>?3) ORDER BY public_id ASC LIMIT ?4")).map_err(|_| StoreError::Unavailable)?;
            let rows = stmt.query_map(params![caller,now,after,limit as i64], |row| {
                let binding = StoredResponse { public_id:row.get(0)?, upstream_id:row.get(1)?, caller:row.get(2)?, alias:row.get(3)?, upstream:row.get(4)?, account:row.get(5)?, model:row.get(6)?, base_url:row.get(7)? };
                let raw: String = row.get(8)?;
                if raw.len() > 65_536 { return Err(rusqlite::Error::FromSqlConversionFailure(8, rusqlite::types::Type::Text, Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, "metadata too large")))); }
                let metadata = serde_json::from_str(&raw).map_err(|e| rusqlite::Error::FromSqlConversionFailure(8, rusqlite::types::Type::Text, Box::new(e)))?;
                Ok((binding,metadata))
            }).map_err(|_| StoreError::Unavailable)?;
            rows.collect::<rusqlite::Result<Vec<_>>>().map_err(|_| StoreError::Unavailable)
        }).await.map_err(|_| StoreError::Unavailable)?
    }
}

fn encode_metadata(metadata: &serde_json::Value) -> Result<String, StoreError> {
    if !metadata.is_object() {
        return Err(StoreError::Unavailable);
    }
    let raw = serde_json::to_string(metadata).map_err(|_| StoreError::Unavailable)?;
    if raw.len() > 65_536 {
        return Err(StoreError::Unavailable);
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {

    fn now() -> Result<i64, std::num::TryFromIntError> {
        i64::try_from(crate::auth::unix_seconds().expect("test system clock"))
    }

    use super::*;
    use serde_json::json;

    fn binding(id: &str, caller: &str) -> StoredResponse {
        StoredResponse {
            public_id: id.into(),
            upstream_id: format!("upstream-{id}"),
            caller: caller.into(),
            alias: "public-model".into(),
            upstream: "provider".into(),
            account: "account".into(),
            model: "provider-model".into(),
            base_url: "https://example.test/v1".into(),
        }
    }

    #[tokio::test]
    async fn migrates_v1_and_enforces_resource_expiry_and_caller() {
        let path = std::env::temp_dir().join(format!(
            "sluice-response-v1-{}.sqlite",
            uuid::Uuid::new_v4()
        ));
        let before = now().unwrap();
        let legacy = binding("legacy", "team-a");
        {
            let conn = SqliteConnection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE responses (
                public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL, caller TEXT NOT NULL,
                alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL, model TEXT NOT NULL,
                base_url TEXT NOT NULL, expires_at INTEGER NOT NULL
            ); CREATE INDEX responses_expires_at ON responses(expires_at); PRAGMA user_version=1;").unwrap();
            conn.execute(
                "INSERT INTO responses VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    legacy.public_id,
                    legacy.upstream_id,
                    legacy.caller,
                    legacy.alias,
                    legacy.upstream,
                    legacy.account,
                    legacy.model,
                    legacy.base_url,
                    before + 3600
                ],
            )
            .unwrap();
        }
        let store = ResponseStore::open(&ResponseStoreConfig {
            path,
            ttl_secs: 3600,
            shared_postgres: false,
        })
        .unwrap();
        assert_eq!(
            store.lookup("team-a", "legacy").await.unwrap(),
            Some(legacy)
        );
        assert!(
            store
                .list_resources("team-a", None, 100)
                .await
                .unwrap()
                .is_empty()
        );
        let metadata = json!({"name":"cache-a","model":"public-model"});
        let expiry = now().unwrap() + 300;
        store
            .insert_resource(binding("cache-a", "team-a"), metadata.clone(), expiry)
            .await
            .unwrap();
        store
            .insert_resource(
                binding("cache-b", "team-b"),
                json!({"name":"cache-b"}),
                expiry,
            )
            .await
            .unwrap();
        let local_before = now().unwrap();
        store
            .insert_resource(
                binding("cache-c", "team-b"),
                json!({"name":"cache-c"}),
                local_before + 7200,
            )
            .await
            .unwrap();
        let local_after = now().unwrap();
        let listed = store.list_resources("team-a", None, 100).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].0.public_id, "cache-a");
        assert_eq!(listed[0].1, metadata);
        assert_eq!(
            store.list_resources("team-b", None, 100).await.unwrap()[0]
                .0
                .public_id,
            "cache-b"
        );
        assert!(
            store
                .list_resources("team-c", None, 100)
                .await
                .unwrap()
                .is_empty()
        );
        let local_expiry = {
            let conn = store.connection.lock().unwrap();
            let Connection::Sqlite(sqlite) = &*conn else {
                panic!("expected SQLite");
            };
            let version: i64 = sqlite
                .pragma_query_value(None, "user_version", |row| row.get(0))
                .unwrap();
            assert_eq!(version, 2);
            let capped: i64 = conn
                .query_row(
                    "SELECT expires_at FROM responses WHERE public_id='cache-c'",
                    [0i64; 0],
                    |row| row.get(0),
                )
                .unwrap();
            assert!((local_before + 3600..=local_after + 3600).contains(&capped));
            conn.query_row(
                "SELECT expires_at FROM responses WHERE public_id='cache-a'",
                [0i64; 0],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
        };
        assert_eq!(local_expiry, expiry);
        let sooner = now().unwrap() + 100;
        store
            .update_resource("team-a", "cache-a", json!({"name":"cache-a"}), sooner)
            .await
            .unwrap();
        {
            let conn = store.connection.lock().unwrap();
            let actual: i64 = conn
                .query_row(
                    "SELECT expires_at FROM responses WHERE public_id='cache-a'",
                    [0i64; 0],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(actual, sooner);
            conn.execute(
                "UPDATE responses SET expires_at=?1 WHERE public_id='cache-a'",
                [now().unwrap() - 1],
            )
            .unwrap();
        }
        assert!(
            store
                .list_resources("team-a", None, 100)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .update_resource("team-a", "cache-a", json!({}), expiry)
                .await,
            Err(StoreError::Conflict)
        );
    }
}
