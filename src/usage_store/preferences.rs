use super::Store;
use super::database::{Queries, Row};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering},
};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    #[default]
    System,
    Light,
    Dark,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Preferences {
    pub display_name: String,
    pub default_model: Option<String>,
    pub streaming: bool,
    pub theme: Theme,
}
impl Default for Preferences {
    fn default() -> Self {
        Self {
            display_name: String::new(),
            default_model: None,
            streaming: true,
            theme: Theme::System,
        }
    }
}
impl Preferences {
    pub fn validate(&self) -> Result<(), ()> {
        if self.display_name.chars().count() > 60 || self.display_name.chars().any(char::is_control)
        {
            return Err(());
        }
        if self.default_model.as_ref().is_some_and(|name| {
            name.is_empty()
                || name.len() > 256
                || name.trim() != name
                || name.chars().any(char::is_control)
        }) {
            return Err(());
        }
        Ok(())
    }
}
fn valid_caller(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE user_preferences (
        caller TEXT PRIMARY KEY NOT NULL, display_name TEXT NOT NULL, default_model TEXT,
        streaming INTEGER NOT NULL, theme TEXT NOT NULL
    );",
    )
}
pub(super) fn migrate_announcement_reads(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE user_announcement_reads (
            caller TEXT NOT NULL,
            announcement_id TEXT NOT NULL,
            read_at INTEGER NOT NULL,
            PRIMARY KEY(caller,announcement_id)
        );",
    )
}

fn valid_announcement_id(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn read_row(row: &Row<'_>) -> rusqlite::Result<Preferences> {
    let streaming: i64 = row.get(2)?;
    let theme: String = row.get(3)?;
    let value = Preferences {
        display_name: row.get(0)?,
        default_model: row.get(1)?,
        streaming: match streaming {
            0 => false,
            1 => true,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        theme: match theme.as_str() {
            "system" => Theme::System,
            "light" => Theme::Light,
            "dark" => Theme::Dark,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
    };
    value
        .validate()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(value)
}
impl Store {
    pub async fn announcement_reads(
        &self,
        caller: &str,
        ids: &[String],
    ) -> Result<BTreeSet<String>, ()> {
        if !valid_caller(caller)
            || ids.len() > 10
            || ids.iter().any(|id| !valid_announcement_id(id))
            || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let caller = caller.to_owned();
        let ids = ids.to_vec();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| ())?;
            let tx = db.transaction().map_err(|_| ())?;
            let mut found = BTreeSet::new();
            for id in ids {
                let read_at = tx.query_row(
                    "SELECT read_at FROM user_announcement_reads WHERE caller=?1 AND announcement_id=?2",
                    params![caller, id],
                    |row| row.get::<_, i64>(0),
                ).optional().map_err(|_| ())?;
                if let Some(read_at) = read_at {
                    if read_at <= 0 {
                        return Err(());
                    }
                    found.insert(id);
                }
            }
            tx.commit().map_err(|_| ())?;
            Ok(found)
        }).await.map_err(|_| ())?
    }

    pub async fn mark_announcement_read(&self, caller: &str, id: &str) -> Result<(), ()> {
        if !valid_caller(caller)
            || !valid_announcement_id(id)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let caller = caller.to_owned();
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| ())?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| ())?;
            let read_at = tx.resource_now().map_err(|_| ())?;
            if read_at <= 0 {
                return Err(());
            }
            tx.execute(
                "INSERT INTO user_announcement_reads(caller,announcement_id,read_at) VALUES (?1,?2,?3) ON CONFLICT(caller,announcement_id) DO NOTHING",
                params![caller, id, read_at],
            ).map_err(|_| ())?;
            tx.commit().map_err(|_| ())
        }).await.map_err(|_| ())?
    }

    pub async fn preferences(&self, caller: &str) -> Result<Preferences, ()> {
        if !valid_caller(caller) || self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        let caller = caller.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn=connection.lock().map_err(|_|())?;
            Ok(conn.query_row("SELECT display_name,default_model,streaming,theme FROM user_preferences WHERE caller=?1",[caller],read_row).optional().map_err(|_|())?.unwrap_or_default())
        }).await.map_err(|_|())?
    }
    pub async fn save_preferences(&self, caller: &str, value: &Preferences) -> Result<(), ()> {
        if !valid_caller(caller) || value.validate().is_err() || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let caller = caller.to_owned();
        let value = value.clone();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|())?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|())?;
            let theme=match value.theme {Theme::System=>"system",Theme::Light=>"light",Theme::Dark=>"dark"};
            tx.execute("INSERT INTO user_preferences(caller,display_name,default_model,streaming,theme) VALUES (?1,?2,?3,?4,?5)
                ON CONFLICT(caller) DO UPDATE SET display_name=excluded.display_name,default_model=excluded.default_model,streaming=excluded.streaming,theme=excluded.theme",
                params![caller,value.display_name,value.default_model,value.streaming,theme]).map_err(|_|())?;
            let saved=tx.query_row("SELECT display_name,default_model,streaming,theme FROM user_preferences WHERE caller=?1",[&caller],read_row).map_err(|_|())?;
            if saved!=value {return Err(());}
            tx.commit().map_err(|_|())
        }).await.map_err(|_|())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn announcement_ids_are_fixed_lowercase_sha256() {
        assert!(valid_announcement_id(&"a1".repeat(32)));
        assert!(!valid_announcement_id(&"A1".repeat(32)));
        assert!(!valid_announcement_id(&"a1".repeat(31)));
        assert!(!valid_announcement_id(&"g1".repeat(32)));
    }

    #[test]
    fn announcement_table_separates_callers_and_deduplicates() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        let tx = db.transaction().unwrap();
        migrate_announcement_reads(&tx).unwrap();
        let id = "a1".repeat(32);
        for caller in ["one", "one", "two"] {
            tx.execute(
                "INSERT INTO user_announcement_reads(caller,announcement_id,read_at) VALUES (?1,?2,?3) ON CONFLICT(caller,announcement_id) DO NOTHING",
                params![caller, id, 123],
            ).unwrap();
        }
        let count: i64 = tx
            .query_row("SELECT count(*) FROM user_announcement_reads", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 2);
        tx.commit().unwrap();
    }

    #[test]
    fn validates_names_and_defaults() {
        let value = Preferences::default();
        assert!(value.validate().is_ok());
        assert!(value.streaming);
        assert_eq!(value.theme, Theme::System);
        let mut invalid = value.clone();
        invalid.display_name = "界".repeat(61);
        assert!(invalid.validate().is_err());
        invalid.display_name = "bad\nname".into();
        assert!(invalid.validate().is_err());
        invalid.display_name.clear();
        invalid.default_model = Some(" model ".into());
        assert!(invalid.validate().is_err());
    }
}
