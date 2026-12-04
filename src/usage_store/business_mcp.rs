//! Durable records of business MCP tool calls.
//!
//! A row is written as a dispatch intent before the upstream request is sent
//! and finalized afterwards. It starts out marked as an unknown result, so a
//! crash between the two leaves an honest record. Arguments and results are
//! never stored.
use super::{
    Store,
    database::{Connection, Queries, Transaction},
};
use rusqlite::params;
use serde::Serialize;
use std::sync::{Arc, atomic::Ordering};

pub(super) const SCHEMA: &str = "
CREATE TABLE business_mcp_calls (
    request_id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, team_id TEXT, member_id TEXT,
    service TEXT NOT NULL, tool TEXT NOT NULL, state TEXT NOT NULL, status TEXT,
    dispatches INTEGER NOT NULL, result_unknown INTEGER NOT NULL,
    cost_state TEXT NOT NULL, cost_micros INTEGER,
    started_at INTEGER NOT NULL, finished_at INTEGER, duration_ms INTEGER
);
CREATE INDEX business_mcp_calls_caller ON business_mcp_calls(caller, started_at);
";

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(SCHEMA)
}

pub(crate) struct CallIntent {
    pub request_id: String,
    pub caller: String,
    pub team: Option<String>,
    pub member: Option<String>,
    pub service: String,
    pub tool: String,
    pub price_micros: Option<u64>,
}

pub(crate) struct CallOutcome {
    pub request_id: String,
    pub status: String,
    pub dispatches: u32,
    pub result_unknown: bool,
    pub duration_ms: u64,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub(crate) struct CallRecord {
    pub request_id: String,
    pub caller: String,
    pub team: Option<String>,
    pub member: Option<String>,
    pub service: String,
    pub tool: String,
    pub state: String,
    pub status: Option<String>,
    pub dispatches: i64,
    pub result_unknown: bool,
    pub cost_state: String,
    pub cost_micros: Option<i64>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub duration_ms: Option<i64>,
}

fn valid_text(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

impl CallRecord {
    /// Rows are checked when read because the schema carries no constraints.
    fn valid(&self) -> bool {
        let finished = self.state == "finished";
        (finished || self.state == "intent")
            && (self.cost_state == "unknown" && self.cost_micros.is_none()
                || self.cost_state == "fixed" && self.cost_micros.is_some_and(|v| v > 0))
            && self.dispatches >= 0
            && self.started_at > 0
            && finished == (self.status.is_some() && self.finished_at.is_some())
            && (finished || self.result_unknown)
    }
}

/// Starts a write transaction. PostgreSQL takes the shared write gate, as
/// dispatch intents do, so call records never serialize other writers.
fn write(db: &mut Connection) -> rusqlite::Result<Transaction<'_>> {
    if matches!(db, Connection::Sqlite(_)) {
        db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
    } else {
        db.dispatch_transaction()?
            .ok_or(rusqlite::Error::InvalidQuery)
    }
}

impl Store {
    pub(crate) async fn record_call_intent(&self, intent: CallIntent) -> Result<(), ()> {
        let price = intent
            .price_micros
            .map(i64::try_from)
            .transpose()
            .map_err(|_| ())?;
        if ![
            &intent.request_id,
            &intent.caller,
            &intent.service,
            &intent.tool,
        ]
        .into_iter()
        .all(|value| valid_text(value))
            || [&intent.team, &intent.member]
                .into_iter()
                .flatten()
                .any(|value| !valid_text(value))
            || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let started = crate::auth::unix_seconds()
            .and_then(|s| i64::try_from(s).ok())
            .ok_or(())?;
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| ())?;
            let tx = write(&mut db).map_err(|_| ())?;
            let cost_state = if price.is_some() { "fixed" } else { "unknown" };
            tx.execute(
                "INSERT INTO business_mcp_calls(request_id,caller,team_id,member_id,service,tool,state,status,dispatches,result_unknown,cost_state,cost_micros,started_at)
                 VALUES (?1,?2,?3,?4,?5,?6,'intent',NULL,1,1,?7,?8,?9)",
                params![intent.request_id, intent.caller, intent.team, intent.member,
                    intent.service, intent.tool, cost_state, price, started],
            ).map_err(|_| ())?;
            tx.commit().map_err(|_| ())
        })
        .await
        .map_err(|_| ())?
    }

    pub(crate) async fn finish_call(&self, outcome: CallOutcome) -> Result<(), ()> {
        if !valid_text(&outcome.request_id)
            || !valid_text(&outcome.status)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let finished = crate::auth::unix_seconds()
            .and_then(|s| i64::try_from(s).ok())
            .ok_or(())?;
        let duration = i64::try_from(outcome.duration_ms).map_err(|_| ())?;
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| ())?;
            let tx = write(&mut db).map_err(|_| ())?;
            let changed = tx
                .execute(
                    "UPDATE business_mcp_calls SET state='finished',status=?2,dispatches=?3,result_unknown=?4,finished_at=?5,duration_ms=?6
                     WHERE request_id=?1 AND state='intent'",
                    params![outcome.request_id, outcome.status, i64::from(outcome.dispatches),
                        i64::from(outcome.result_unknown), finished, duration],
                )
                .map_err(|_| ())?;
            if changed != 1 {
                return Err(());
            }
            tx.commit().map_err(|_| ())
        })
        .await
        .map_err(|_| ())?
    }

    /// Newest-first call records for reconciling unknown results.
    pub(crate) async fn business_calls(
        &self,
        caller: Option<String>,
        unknown_only: bool,
        limit: usize,
    ) -> Result<Vec<CallRecord>, ()> {
        if caller.as_deref().is_some_and(|c| !valid_text(c))
            || !(1..=1000).contains(&limit)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| ())?;
            let mut statement = connection.prepare(
                "SELECT request_id,caller,team_id,member_id,service,tool,state,status,dispatches,result_unknown,cost_state,cost_micros,started_at,finished_at,duration_ms
                 FROM business_mcp_calls
                 WHERE (CAST(?1 AS TEXT) IS NULL OR caller=?1) AND (?2=0 OR result_unknown=1)
                 ORDER BY started_at DESC,request_id DESC LIMIT ?3",
            ).map_err(|_| ())?;
            let rows: Vec<CallRecord> = statement
                .query_map(params![caller, i64::from(unknown_only), limit as i64], |row| {
                    let unknown: i64 = row.get(9)?;
                    Ok((
                        CallRecord {
                            request_id: row.get(0)?,
                            caller: row.get(1)?,
                            team: row.get(2)?,
                            member: row.get(3)?,
                            service: row.get(4)?,
                            tool: row.get(5)?,
                            state: row.get(6)?,
                            status: row.get(7)?,
                            dispatches: row.get(8)?,
                            result_unknown: unknown == 1,
                            cost_state: row.get(10)?,
                            cost_micros: row.get(11)?,
                            started_at: row.get(12)?,
                            finished_at: row.get(13)?,
                            duration_ms: row.get(14)?,
                        },
                        matches!(unknown, 0 | 1),
                    ))
                })
                .map_err(|_| ())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| ())?
                .into_iter()
                .map(|(record, flag_ok)| (flag_ok && record.valid()).then_some(record).ok_or(()))
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })
        .await
        .map_err(|_| ())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> CallRecord {
        CallRecord {
            request_id: "r".into(),
            caller: "a".into(),
            team: None,
            member: None,
            service: "s".into(),
            tool: "t".into(),
            state: "intent".into(),
            status: None,
            dispatches: 1,
            result_unknown: true,
            cost_state: "unknown".into(),
            cost_micros: None,
            started_at: 1,
            finished_at: None,
            duration_ms: None,
        }
    }

    #[test]
    fn schema_has_no_check_constraints_and_is_current() {
        assert!(!SCHEMA.to_ascii_uppercase().contains("CHECK"));
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        Store::migrate_sqlite(&mut db).unwrap();
        let table: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='business_mcp_calls' AND upper(sql) NOT LIKE '%CHECK%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(table, 1);
        let version: i64 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 21);
    }

    #[test]
    fn rows_are_validated_on_read() {
        assert!(record().valid());
        let mut finished = record();
        finished.state = "finished".into();
        assert!(!finished.valid());
        finished.status = Some("ok".into());
        finished.finished_at = Some(2);
        finished.result_unknown = false;
        assert!(finished.valid());
        let mut bad = record();
        bad.cost_state = "fixed".into();
        assert!(!bad.valid());
        bad.cost_micros = Some(5);
        assert!(bad.valid());
        let mut bad = record();
        bad.state = "other".into();
        assert!(!bad.valid());
        let mut bad = record();
        bad.result_unknown = false;
        assert!(!bad.valid());
    }
}
