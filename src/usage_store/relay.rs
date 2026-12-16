//! Storage for relay-station operator settings, groups and self-service users.
//!
//! `relay_state` carries two revisions: one for settings and one for the user
//! directory (users and groups). Every write bumps the matching revision with a
//! compare-and-set, so concurrent editors conflict instead of overwriting each
//! other, and other nodes notice changes by polling one row.
use super::{
    Store,
    database::{Queries, Transaction},
};
use crate::local_auth_crypto::SealedSecret;
use crate::relay::settings::{Row, StoredSecret};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::sync::{Arc, atomic::Ordering};

mod directory;
pub(crate) use directory::{DirectoryError, MAX_PAGE as RELAY_PAGE, NewUser, UserPatch};

/// No CHECK constraints: kinds, states and invariants are validated in Rust.
pub(super) const SCHEMA: &str = "
CREATE TABLE relay_state (
    singleton INTEGER PRIMARY KEY NOT NULL, settings_revision INTEGER NOT NULL,
    directory_revision INTEGER NOT NULL, setup_completed_at INTEGER
);
CREATE TABLE site_settings (
    key TEXT PRIMARY KEY NOT NULL, value_json TEXT, secret_key_id TEXT, secret_nonce BLOB,
    secret_ciphertext BLOB, secret_last4 TEXT, revision INTEGER NOT NULL,
    updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL
);
CREATE TABLE relay_groups (
    id TEXT PRIMARY KEY NOT NULL, name TEXT NOT NULL, price_multiplier_ppm INTEGER NOT NULL,
    models_json TEXT NOT NULL, rpm INTEGER, concurrency INTEGER, daily_limit_micros INTEGER,
    is_default INTEGER NOT NULL, revision INTEGER NOT NULL,
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
CREATE TABLE relay_users (
    team_id TEXT NOT NULL, member_id TEXT NOT NULL, caller TEXT NOT NULL UNIQUE,
    username TEXT NOT NULL UNIQUE, email TEXT UNIQUE, email_verified_at INTEGER,
    display_name TEXT NOT NULL, group_id TEXT NOT NULL REFERENCES relay_groups(id),
    site_role TEXT, status TEXT NOT NULL, inviter_caller TEXT, revision INTEGER NOT NULL,
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
    PRIMARY KEY(team_id, member_id),
    FOREIGN KEY(team_id, member_id) REFERENCES identity_members(team_id, id)
);
CREATE INDEX relay_users_group ON relay_users(group_id);
CREATE INDEX relay_users_revision ON relay_users(revision, caller);
CREATE INDEX relay_users_role ON relay_users(site_role);
";

/// Rows both backends need before any relay write: the revision singleton and,
/// on a fresh store only, a default group that sells every model at base price.
/// The default group can be edited but never deleted, so the table never
/// becomes empty again and the seed never resurrects anything.
pub(super) const SEED: &str = "INSERT INTO relay_state(singleton,settings_revision,directory_revision) VALUES(1,0,0) ON CONFLICT(singleton) DO NOTHING;
INSERT INTO relay_groups(id,name,price_multiplier_ppm,models_json,rpm,concurrency,daily_limit_micros,is_default,revision,created_at,updated_at)
SELECT 'default','default',1000000,'[\"*\"]',CAST(NULL AS BIGINT),CAST(NULL AS BIGINT),CAST(NULL AS BIGINT),1,0,0,0 WHERE NOT EXISTS (SELECT 1 FROM relay_groups);";

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(SCHEMA)?;
    tx.execute_batch(SEED)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RelayStoreError {
    Conflict,
    Invalid,
    Unavailable,
}

pub(crate) enum SettingWrite {
    Value {
        key: String,
        json: String,
    },
    Secret {
        key: String,
        sealed: SealedSecret,
        last4: String,
    },
    Delete {
        key: String,
    },
}

fn read_secret(
    key_id: Option<String>,
    nonce: Option<Vec<u8>>,
    ciphertext: Option<Vec<u8>>,
    last4: Option<String>,
) -> Result<Option<StoredSecret>, ()> {
    match (key_id, nonce, ciphertext, last4) {
        (None, None, None, None) => Ok(None),
        (Some(key_id), Some(nonce), Some(ciphertext), Some(last4)) => Ok(Some(StoredSecret {
            sealed: SealedSecret {
                key_id,
                nonce: <[u8; 12]>::try_from(nonce).map_err(|_| ())?,
                ciphertext,
            },
            last4,
        })),
        _ => Err(()),
    }
}

fn now(tx: &Transaction<'_>) -> Result<i64, RelayStoreError> {
    tx.resource_now()
        .ok()
        .filter(|now| *now > 0)
        .ok_or(RelayStoreError::Unavailable)
}

impl Store {
    pub(crate) async fn relay_revisions(&self) -> Result<(u64, u64), ()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| ())?;
            let (settings, directory): (i64, i64) = conn
                .query_row(
                    "SELECT settings_revision,directory_revision FROM relay_state WHERE singleton=1",
                    params![],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|_| ())?;
            Ok((
                u64::try_from(settings).map_err(|_| ())?,
                u64::try_from(directory).map_err(|_| ())?,
            ))
        })
        .await
        .map_err(|_| ())?
    }

    /// The settings revision and every stored row, read in one transaction.
    pub(crate) async fn site_settings(&self) -> Result<(u64, Vec<Row>), ()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| ())?;
            let tx = conn.transaction().map_err(|_| ())?;
            let revision: i64 = tx
                .query_row(
                    "SELECT settings_revision FROM relay_state WHERE singleton=1",
                    params![],
                    |row| row.get(0),
                )
                .map_err(|_| ())?;
            let mut rows = Vec::new();
            {
                let mut stmt = tx
                    .prepare("SELECT key,value_json,secret_key_id,secret_nonce,secret_ciphertext,secret_last4,updated_at,updated_by FROM site_settings ORDER BY key")
                    .map_err(|_| ())?;
                let raw = stmt
                    .query_map(params![], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<Vec<u8>>>(3)?,
                            row.get::<_, Option<Vec<u8>>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                            row.get::<_, i64>(6)?,
                            row.get::<_, String>(7)?,
                        ))
                    })
                    .map_err(|_| ())?;
                for item in raw {
                    let (key, value_json, key_id, nonce, ciphertext, last4, updated_at, updated_by) =
                        item.map_err(|_| ())?;
                    rows.push(Row {
                        key,
                        value_json,
                        secret: read_secret(key_id, nonce, ciphertext, last4)?,
                        updated_at: u64::try_from(updated_at).map_err(|_| ())?,
                        updated_by,
                    });
                }
            }
            tx.commit().map_err(|_| ())?;
            Ok((u64::try_from(revision).map_err(|_| ())?, rows))
        })
        .await
        .map_err(|_| ())?
    }

    /// Applies all writes atomically when the settings revision still equals
    /// `expected`, and returns the new revision.
    pub(crate) async fn update_site_settings(
        &self,
        expected: u64,
        writes: Vec<SettingWrite>,
        actor: String,
    ) -> Result<u64, RelayStoreError> {
        if writes.is_empty() || actor.is_empty() || actor.len() > 256 {
            return Err(RelayStoreError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(RelayStoreError::Unavailable);
        }
        let expected = i64::try_from(expected).map_err(|_| RelayStoreError::Invalid)?;
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let unavailable = |_| RelayStoreError::Unavailable;
            let mut conn = connection.lock().map_err(|_| RelayStoreError::Unavailable)?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(unavailable)?;
            let bumped = tx
                .execute(
                    "UPDATE relay_state SET settings_revision=settings_revision+1 WHERE singleton=1 AND settings_revision=?1",
                    params![expected],
                )
                .map_err(unavailable)?;
            if bumped != 1 {
                return Err(RelayStoreError::Conflict);
            }
            let revision = expected + 1;
            let now = now(&tx)?;
            for write in writes {
                match write {
                    SettingWrite::Value { key, json } => tx.execute(
                        "INSERT INTO site_settings(key,value_json,secret_key_id,secret_nonce,secret_ciphertext,secret_last4,revision,updated_at,updated_by) VALUES(?1,?2,NULL,NULL,NULL,NULL,?3,?4,?5)
                         ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,secret_key_id=NULL,secret_nonce=NULL,secret_ciphertext=NULL,secret_last4=NULL,revision=excluded.revision,updated_at=excluded.updated_at,updated_by=excluded.updated_by",
                        params![key, json, revision, now, actor],
                    ),
                    SettingWrite::Secret { key, sealed, last4 } => tx.execute(
                        "INSERT INTO site_settings(key,value_json,secret_key_id,secret_nonce,secret_ciphertext,secret_last4,revision,updated_at,updated_by) VALUES(?1,NULL,?2,?3,?4,?5,?6,?7,?8)
                         ON CONFLICT(key) DO UPDATE SET value_json=NULL,secret_key_id=excluded.secret_key_id,secret_nonce=excluded.secret_nonce,secret_ciphertext=excluded.secret_ciphertext,secret_last4=excluded.secret_last4,revision=excluded.revision,updated_at=excluded.updated_at,updated_by=excluded.updated_by",
                        params![key, sealed.key_id, sealed.nonce.to_vec(), sealed.ciphertext, last4, revision, now, actor],
                    ),
                    SettingWrite::Delete { key } => {
                        tx.execute("DELETE FROM site_settings WHERE key=?1", params![key])
                    }
                }
                .map_err(unavailable)?;
            }
            let stored: Option<i64> = tx
                .query_row(
                    "SELECT settings_revision FROM relay_state WHERE singleton=1",
                    params![],
                    |row| row.get(0),
                )
                .optional()
                .map_err(unavailable)?;
            if stored != Some(revision) {
                return Err(RelayStoreError::Unavailable);
            }
            tx.commit().map_err(unavailable)?;
            u64::try_from(revision).map_err(|_| RelayStoreError::Unavailable)
        })
        .await
        .map_err(|_| RelayStoreError::Unavailable)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_adds_no_check_constraints() {
        assert!(!SCHEMA.to_ascii_uppercase().contains("CHECK"));
    }

    #[tokio::test]
    async fn settings_updates_are_revisioned_and_conflict() {
        let path =
            std::env::temp_dir().join(format!("sluice-relay-{}.sqlite", uuid::Uuid::new_v4()));
        let config: super::super::UsageConfig =
            toml::from_str(&format!("path = {:?}", path.to_str().unwrap())).unwrap();
        let store = Store::open(&config).unwrap();
        assert_eq!(store.relay_revisions().await.unwrap(), (0, 0));
        let revision = store
            .update_site_settings(
                0,
                vec![SettingWrite::Value {
                    key: "site.name".into(),
                    json: "\"Relay\"".into(),
                }],
                "op".into(),
            )
            .await
            .unwrap();
        assert_eq!(revision, 1);
        // A writer that read revision 0 must not overwrite revision 1.
        assert_eq!(
            store
                .update_site_settings(
                    0,
                    vec![SettingWrite::Delete {
                        key: "site.name".into()
                    }],
                    "op".into()
                )
                .await,
            Err(RelayStoreError::Conflict)
        );
        let sealed = SealedSecret {
            key_id: "k".into(),
            nonce: [3; 12],
            ciphertext: vec![9; 20],
        };
        store
            .update_site_settings(
                1,
                vec![SettingWrite::Secret {
                    key: "smtp.password".into(),
                    sealed,
                    last4: "abcd".into(),
                }],
                "op2".into(),
            )
            .await
            .unwrap();
        let (revision, rows) = store.site_settings().await.unwrap();
        assert_eq!(revision, 2);
        assert_eq!(rows.len(), 2);
        let secret = rows.iter().find(|row| row.key == "smtp.password").unwrap();
        assert!(secret.value_json.is_none());
        let stored = secret.secret.as_ref().unwrap();
        assert_eq!(
            (stored.sealed.nonce, stored.last4.as_str()),
            ([3; 12], "abcd")
        );
        assert_eq!(store.relay_revisions().await.unwrap(), (2, 0));
        drop(store);
        let _ = std::fs::remove_file(&path);
    }
}
