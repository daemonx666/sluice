use super::Store;
use super::database::{Queries, Row, Transaction};
use crate::admin_http::Role;
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::Ordering};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionSpec {
    pub endpoint: String,
    pub role: Role,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtensionVersion {
    pub id: String,
    pub version: String,
    pub role: Role,
    #[serde(skip)]
    pub endpoint: String,
}
#[derive(Clone, Debug, Serialize)]
pub struct ExtensionSummary {
    pub id: String,
    pub active_version: Option<String>,
    pub previous_version: Option<String>,
    pub generation: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtensionState {
    pub id: String,
    pub active_version: Option<String>,
    pub previous_version: Option<String>,
    pub generation: u64,
    pub versions: Vec<ExtensionVersion>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtensionError {
    Invalid,
    NotFound,
    Conflict,
    Unavailable,
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}
fn valid_endpoint(value: &str) -> bool {
    if value.is_empty()
        || value.len() > 2048
        || value.trim() != value
        || value.chars().any(char::is_control)
    {
        return false;
    }
    let Ok(url) = reqwest::Url::parse(value) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}
fn role_text(role: Role) -> &'static str {
    match role {
        Role::Viewer => "viewer",
        Role::Operator => "operator",
    }
}
fn read_role(value: &str) -> rusqlite::Result<Role> {
    match value {
        "viewer" => Ok(Role::Viewer),
        "operator" => Ok(Role::Operator),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}
pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE extensions (
        id TEXT PRIMARY KEY NOT NULL, active_version TEXT, previous_version TEXT, generation INTEGER NOT NULL
    );
    CREATE TABLE extension_versions (
        extension_id TEXT NOT NULL REFERENCES extensions(id), version TEXT NOT NULL,
        endpoint TEXT NOT NULL, role TEXT NOT NULL, PRIMARY KEY(extension_id,version)
    );")
}
fn db_error(error: rusqlite::Error) -> ExtensionError {
    match error {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            ExtensionError::Conflict
        }
        _ => ExtensionError::Unavailable,
    }
}
fn version_row(row: &Row<'_>) -> rusqlite::Result<ExtensionVersion> {
    let id: String = row.get(0)?;
    let version: String = row.get(1)?;
    let endpoint: String = row.get(2)?;
    let role: String = row.get(3)?;
    if !valid_id(&id) || !valid_id(&version) || !valid_endpoint(&endpoint) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(ExtensionVersion {
        id,
        version,
        endpoint,
        role: read_role(&role)?,
    })
}
fn summary(tx: &Transaction<'_>, id: &str) -> Result<ExtensionSummary, ExtensionError> {
    let row: Option<(Option<String>, Option<String>, i64)> = tx
        .query_row(
            "SELECT active_version,previous_version,generation FROM extensions WHERE id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| ExtensionError::Unavailable)?;
    let Some((active, previous, generation)) = row else {
        return Err(ExtensionError::NotFound);
    };
    if !valid_id(id)
        || generation < 0
        || active.as_ref().is_some_and(|v| !valid_id(v))
        || previous.as_ref().is_some_and(|v| !valid_id(v))
        || (active.is_none() && previous.is_some())
        || (active.is_some() && active == previous)
        || (generation == 0 && active.is_some())
        || (generation > 0 && active.is_none())
    {
        return Err(ExtensionError::Unavailable);
    }
    Ok(ExtensionSummary {
        id: id.into(),
        active_version: active,
        previous_version: previous,
        generation: generation as u64,
    })
}
fn state(tx: &Transaction<'_>, id: &str) -> Result<ExtensionState, ExtensionError> {
    let ExtensionSummary {
        active_version: active,
        previous_version: previous,
        generation,
        ..
    } = summary(tx, id)?;
    let mut stmt=tx.prepare("SELECT extension_id,version,endpoint,role FROM extension_versions WHERE extension_id=?1 ORDER BY version ASC LIMIT 1025").map_err(|_|ExtensionError::Unavailable)?;
    let versions = stmt
        .query_map([id], version_row)
        .map_err(|_| ExtensionError::Unavailable)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| ExtensionError::Unavailable)?;
    if versions.is_empty()
        || versions.len() > 1024
        || active
            .as_ref()
            .is_some_and(|v| !versions.iter().any(|item| &item.version == v))
        || previous
            .as_ref()
            .is_some_and(|v| !versions.iter().any(|item| &item.version == v))
    {
        return Err(ExtensionError::Unavailable);
    }
    Ok(ExtensionState {
        id: id.into(),
        active_version: active,
        previous_version: previous,
        generation,
        versions,
    })
}

impl Store {
    pub async fn install_extension(
        &self,
        id: &str,
        version: &str,
        spec: &ExtensionSpec,
    ) -> Result<ExtensionVersion, ExtensionError> {
        if !valid_id(id) || !valid_id(version) || !valid_endpoint(&spec.endpoint) {
            return Err(ExtensionError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ExtensionError::Unavailable);
        }
        let id = id.to_owned();
        let version = version.to_owned();
        let spec = spec.clone();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|ExtensionError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|ExtensionError::Unavailable)?;
            let inserted = tx.execute("INSERT INTO extensions(id,active_version,previous_version,generation) VALUES (?1,NULL,NULL,0) ON CONFLICT DO NOTHING",[&id]).map_err(db_error)?;
            if inserted != 0 {
                let count:i64 = tx.query_row("SELECT COUNT(*) FROM extensions", rusqlite::params![], |row| row.get(0)).map_err(db_error)?;
                if count > 4096 { return Err(ExtensionError::Conflict); }
            }
            let existing=tx.query_row("SELECT extension_id,version,endpoint,role FROM extension_versions WHERE extension_id=?1 AND version=?2",params![id,version],version_row).optional().map_err(|_|ExtensionError::Unavailable)?;
            let result=if let Some(existing)=existing {
                if existing.endpoint!=spec.endpoint || existing.role!=spec.role {return Err(ExtensionError::Conflict);}
                existing
            } else {
                let count:i64 = tx.query_row("SELECT COUNT(*) FROM extension_versions WHERE extension_id=?1", [&id], |row| row.get(0)).map_err(db_error)?;
                if count >= 1024 { return Err(ExtensionError::Conflict); }
                tx.execute("INSERT INTO extension_versions(extension_id,version,endpoint,role) VALUES (?1,?2,?3,?4)",params![id,version,spec.endpoint,role_text(spec.role)]).map_err(db_error)?;
                tx.query_row("SELECT extension_id,version,endpoint,role FROM extension_versions WHERE extension_id=?1 AND version=?2",params![id,version],version_row).map_err(|_|ExtensionError::Unavailable)?
            };
            state(&tx,&id)?;
            tx.commit().map_err(|_|ExtensionError::Unavailable)?;
            Ok(result)
        }).await.map_err(|_|ExtensionError::Unavailable)?
    }
    pub async fn extensions(&self) -> Result<Vec<ExtensionSummary>, ExtensionError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(ExtensionError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| ExtensionError::Unavailable)?;
            let tx = conn
                .transaction()
                .map_err(|_| ExtensionError::Unavailable)?;
            let ids = {
                let mut stmt = tx
                    .prepare("SELECT id FROM extensions ORDER BY id ASC LIMIT 4097")
                    .map_err(|_| ExtensionError::Unavailable)?;
                let rows = stmt
                    .query_map(rusqlite::params![], |r| r.get::<_, String>(0))
                    .map_err(|_| ExtensionError::Unavailable)?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|_| ExtensionError::Unavailable)?
            };
            if ids.len() > 4096 {
                return Err(ExtensionError::Unavailable);
            }
            ids.iter().map(|id| summary(&tx, id)).collect()
        })
        .await
        .map_err(|_| ExtensionError::Unavailable)?
    }
    pub async fn extension(&self, id: &str) -> Result<ExtensionState, ExtensionError> {
        if !valid_id(id) {
            return Err(ExtensionError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ExtensionError::Unavailable);
        }
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| ExtensionError::Unavailable)?;
            let tx = conn
                .transaction()
                .map_err(|_| ExtensionError::Unavailable)?;
            state(&tx, &id)
        })
        .await
        .map_err(|_| ExtensionError::Unavailable)?
    }
    pub async fn active_extension(&self, id: &str) -> Result<ExtensionVersion, ExtensionError> {
        if !valid_id(id) {
            return Err(ExtensionError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ExtensionError::Unavailable);
        }
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| ExtensionError::Unavailable)?;
            conn.query_row(
                "SELECT v.extension_id,v.version,v.endpoint,v.role FROM extensions e
                 JOIN extension_versions v ON v.extension_id=e.id AND v.version=e.active_version
                 WHERE e.id=?1",
                [&id],
                version_row,
            )
            .optional()
            .map_err(|_| ExtensionError::Unavailable)?
            .ok_or(ExtensionError::NotFound)
        })
        .await
        .map_err(|_| ExtensionError::Unavailable)?
    }
    pub async fn activate_extension(
        &self,
        id: &str,
        expected_generation: u64,
        version: &str,
    ) -> Result<ExtensionState, ExtensionError> {
        if !valid_id(id) || !valid_id(version) || expected_generation > i64::MAX as u64 {
            return Err(ExtensionError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ExtensionError::Unavailable);
        }
        let id = id.to_owned();
        let version = version.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|ExtensionError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|ExtensionError::Unavailable)?;
            let current=state(&tx,&id)?;
            if current.generation!=expected_generation {return Err(ExtensionError::Conflict);}
            if !current.versions.iter().any(|v|v.version==version) {return Err(ExtensionError::NotFound);}
            if current.active_version.as_deref()==Some(version.as_str()) {return Ok(current);}
            let next=current.generation.checked_add(1).filter(|n|*n<=i64::MAX as u64).ok_or(ExtensionError::Unavailable)?;
            let changed=tx.execute("UPDATE extensions SET previous_version=active_version,active_version=?2,generation=?3 WHERE id=?1 AND generation=?4",params![id,version,next as i64,expected_generation as i64]).map_err(|_|ExtensionError::Unavailable)?;
            if changed!=1 {return Err(ExtensionError::Conflict);}
            let result=state(&tx,&id)?;
            tx.commit().map_err(|_|ExtensionError::Unavailable)?;
            Ok(result)
        }).await.map_err(|_|ExtensionError::Unavailable)?
    }
    pub async fn rollback_extension(
        &self,
        id: &str,
        expected_generation: u64,
    ) -> Result<ExtensionState, ExtensionError> {
        if !valid_id(id) || expected_generation > i64::MAX as u64 {
            return Err(ExtensionError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ExtensionError::Unavailable);
        }
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|ExtensionError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|ExtensionError::Unavailable)?;
            let current=state(&tx,&id)?;
            if current.generation!=expected_generation {return Err(ExtensionError::Conflict);}
            if current.previous_version.is_none() {return Err(ExtensionError::Conflict);}
            let next=current.generation.checked_add(1).filter(|n|*n<=i64::MAX as u64).ok_or(ExtensionError::Unavailable)?;
            let changed=tx.execute("UPDATE extensions SET active_version=previous_version,previous_version=active_version,generation=?2 WHERE id=?1 AND generation=?3",params![id,next as i64,expected_generation as i64]).map_err(|_|ExtensionError::Unavailable)?;
            if changed!=1 {return Err(ExtensionError::Conflict);}
            let result=state(&tx,&id)?;
            tx.commit().map_err(|_|ExtensionError::Unavailable)?;
            Ok(result)
        }).await.map_err(|_|ExtensionError::Unavailable)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_ids_and_endpoint() {
        assert!(valid_id("example-v1.2"));
        for id in ["", "..", "a/b", " bad", "a%2fb"] {
            assert!(!valid_id(id));
        }
        assert!(valid_endpoint("https://example.com/ext"));
        for endpoint in [
            "file:///tmp/x",
            "https://user:secret@example.com/",
            "https://example.com/?x=1",
            "https://example.com/#x",
        ] {
            assert!(!valid_endpoint(endpoint));
        }
    }
}
