use super::{Store, database::Queries};
use rusqlite::params;
use std::sync::{Arc, atomic::Ordering};

pub(crate) struct DispatchIntent {
    pub request_id: String,
    pub attempt_index: i64,
    pub caller: String,
    pub alias: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub issued: Option<crate::auth::IssuedKeyDigest>,
}

impl Store {
    pub(crate) async fn record_dispatch(&self, intent: DispatchIntent) -> Result<bool, ()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut connection = connection.lock().map_err(|_| ())?;
            let Some(tx) = connection.dispatch_transaction().map_err(|_| ())? else {
                return Ok(true);
            };
            let allowed = if let Some(digest) = intent.issued {
                let now = crate::auth::unix_seconds().and_then(|s| i64::try_from(s).ok()).ok_or(())?;
                super::identity_issued_keys::resolve_at(&tx, &digest, now)
                    .map_err(|_| ())?.as_deref() == Some(intent.caller.as_str())
            } else {
                super::identity::caller_allowed(&tx, &intent.caller).map_err(|_| ())?
            };
            if !allowed {
                return Ok(false);
            }
            let affected = tx.execute(
                "INSERT INTO sluice_dispatch(request_id,attempt_index,caller,alias,upstream,account,model,dispatched_at)
                 SELECT ?1,?2,?3,?4,?5,?6,?7,?8 WHERE NOT EXISTS
                    (SELECT 1 FROM usage_requests WHERE request_id=?1)
                 ON CONFLICT(request_id,attempt_index) DO NOTHING",
                params![intent.request_id, intent.attempt_index, intent.caller, intent.alias,
                    intent.upstream, intent.account, intent.model,
                    crate::auth::unix_seconds().and_then(|s| i64::try_from(s).ok()).ok_or(())?],
            ).map_err(|_| ())?;
            if affected != 1 {
                return Err(());
            }
            tx.commit().map_err(|_| ())?;
            Ok(true)
        }).await.map_err(|_| ())?
    }
}

#[derive(serde::Serialize)]
pub(crate) struct PendingDispatch {
    request_id: String,
    alias: String,
    dispatched_at: i64,
    attempt: i64,
    held_micros: Option<i64>,
    currency: Option<String>,
}

impl Store {
    pub(crate) async fn pending_dispatches(
        &self,
        caller: &str,
        request_id: Option<String>,
        limit: usize,
    ) -> Result<Vec<PendingDispatch>, ()> {
        if !self.postgres_enabled() || caller.is_empty() || !(1..=1000).contains(&limit) {
            return Err(());
        }
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        tokio::task::spawn_blocking(move || {
            let connection = connection.lock().map_err(|_| ())?;
            let mut statement = connection.prepare(
                "SELECT d.request_id,d.alias,d.dispatched_at,d.attempt_index,
                 CASE WHEN r.state='held' THEN r.held_micros END,
                 CASE WHEN r.state='held' THEN r.currency END
                 FROM sluice_dispatch d
                 LEFT JOIN usage_requests u ON u.request_id=d.request_id
                 LEFT JOIN budget_reservations r ON r.request_id=d.request_id
                 WHERE d.caller=?1 AND (CAST(?2 AS TEXT) IS NULL OR d.request_id=?2)
                 AND (r.state='held' OR (r.state IS NULL AND u.request_id IS NULL))
                 AND NOT EXISTS (SELECT 1 FROM sluice_dispatch next
                                 WHERE next.request_id=d.request_id AND next.attempt_index>d.attempt_index)
                 ORDER BY d.dispatched_at DESC,d.request_id DESC LIMIT ?3",
            ).map_err(|_| ())?;
            statement.query_map(params![caller, request_id, limit as i64], |row| Ok(PendingDispatch {
                request_id: row.get(0)?,
                alias: row.get(1)?,
                dispatched_at: row.get(2)?,
                attempt: row.get(3)?,
                held_micros: row.get(4)?,
                currency: row.get(5)?,
            })).map_err(|_| ())?.collect::<rusqlite::Result<_>>().map_err(|_| ())
        }).await.map_err(|_| ())?
    }
}
