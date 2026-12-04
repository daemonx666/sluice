use super::database::{Queries, Transaction};
use super::{
    Store, UsageRecord,
    wallet::{self, Posting},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};

const DAY: u64 = 86_400;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BudgetPolicy {
    pub daily_limit_micros: u64,
    pub reservation_micros: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    pub callers: BTreeMap<String, BudgetPolicy>,
    #[serde(default)]
    pub admin_key_env: Option<String>,
}

impl BudgetConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.callers.is_empty() {
            return Err("budget callers must not be empty".into());
        }
        for (caller, policy) in &self.callers {
            if !valid_text(caller)
                || policy.reservation_micros == 0
                || policy.daily_limit_micros == 0
                || policy.reservation_micros > policy.daily_limit_micros
                || i64::try_from(policy.daily_limit_micros).is_err()
            {
                return Err("invalid budget policy".into());
            }
        }
        if self
            .admin_key_env
            .as_ref()
            .is_some_and(|name| !valid_text(name) || name.contains('='))
        {
            return Err("invalid budget admin key environment variable".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetError {
    Exhausted,
    WalletInsufficient,
    SubscriptionRequired,
    SubscriptionModelDenied,
    SubscriptionQuota,
    Conflict,
    NotFound,
    Unavailable,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ReserveOptions<'a> {
    pub wallet_enabled: bool,
    pub required_alias: Option<&'a str>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub settled_micros: u64,
    pub held_micros: u64,
    pub unsettled_count: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Reconciled {
    pub request_id: String,
    pub reference: String,
    pub currency: String,
    pub amount_micros: u64,
}

fn valid_text(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn valid_currency(value: &str) -> bool {
    value.len() == 3 && value.bytes().all(|b| b.is_ascii_uppercase())
}
fn integer(value: u64) -> Result<i64, BudgetError> {
    i64::try_from(value).map_err(|_| BudgetError::Unavailable)
}
fn day(now: u64) -> Result<i64, BudgetError> {
    integer(now - now % DAY)
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE budget_reservations (
        request_id TEXT PRIMARY KEY NOT NULL,
        caller TEXT NOT NULL, currency TEXT NOT NULL, day_start INTEGER NOT NULL,
        held_micros INTEGER NOT NULL, state TEXT NOT NULL, actual_micros INTEGER
    );
    CREATE INDEX budget_caller_currency ON budget_reservations(caller, currency, state, day_start);
    CREATE TABLE budget_reconciliations (
        reference TEXT PRIMARY KEY NOT NULL,
        request_id TEXT NOT NULL REFERENCES budget_reservations(request_id),
        currency TEXT NOT NULL, amount_micros INTEGER NOT NULL
    );",
    )
}

fn snapshot(
    tx: &Transaction<'_>,
    caller: &str,
    currency: &str,
    day: i64,
) -> Result<BudgetSnapshot, BudgetError> {
    let invalid: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM budget_reservations WHERE caller=?1 AND currency=?2 AND (state NOT IN ('held','settled','released') OR held_micros < 0 OR (state='settled' AND (actual_micros IS NULL OR actual_micros < 0))))", params![caller,currency], |r| r.get(0)).map_err(|_| BudgetError::Unavailable)?;
    if invalid {
        return Err(BudgetError::Unavailable);
    }
    let (settled, held, count): (i64, i64, i64) = tx.query_row(
        "SELECT CAST(COALESCE(SUM(CASE WHEN state = 'settled' AND day_start = ?3 THEN actual_micros ELSE 0 END),0) AS BIGINT),
         CAST(COALESCE(SUM(CASE WHEN state = 'held' THEN held_micros ELSE 0 END),0) AS BIGINT),
         CAST(COALESCE(SUM(CASE WHEN state = 'held' THEN 1 ELSE 0 END),0) AS BIGINT)
         FROM budget_reservations WHERE caller = ?1 AND currency = ?2", params![caller, currency, day],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).map_err(|_| BudgetError::Unavailable)?;
    Ok(BudgetSnapshot {
        settled_micros: u64::try_from(settled).map_err(|_| BudgetError::Unavailable)?,
        held_micros: u64::try_from(held).map_err(|_| BudgetError::Unavailable)?,
        unsettled_count: u64::try_from(count).map_err(|_| BudgetError::Unavailable)?,
    })
}

impl Store {
    pub async fn reserve_budget(
        &self,
        caller: &str,
        request_id: &str,
        policy: &BudgetPolicy,
        currency: &str,
        now: u64,
        options: ReserveOptions<'_>,
    ) -> Result<(), BudgetError> {
        if !valid_text(caller)
            || !valid_text(request_id)
            || !valid_currency(currency)
            || policy.reservation_micros == 0
            || policy.reservation_micros > policy.daily_limit_micros
            || self.failed.load(Ordering::Acquire)
        {
            return Err(BudgetError::Unavailable);
        }
        let start = day(now)?;
        let now = integer(now)?;
        let wallet_enabled = options.wallet_enabled;
        let required_alias = options.required_alias.map(str::to_owned);
        let hold = integer(policy.reservation_micros)?;
        integer(policy.daily_limit_micros)?;
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let request_id = request_id.to_owned();
        let currency = currency.to_owned();
        let policy = policy.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| BudgetError::Unavailable)?;
            let tx = conn.transaction_for_account(&caller, &currency).map_err(|_| BudgetError::Unavailable)?;
            let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM budget_reservations WHERE request_id=?1 UNION ALL SELECT 1 FROM usage_requests WHERE request_id=?1)", [&request_id], |r| r.get(0)).map_err(|_| BudgetError::Unavailable)?;
            if exists { return Err(BudgetError::Conflict); }
            let subscription_id = required_alias.as_deref().map(|alias|super::subscriptions::authorize(&tx,&caller,&currency,alias,now)).transpose()?;
            let current = snapshot(&tx, &caller, &currency, start)?;
            let used = current.settled_micros.checked_add(current.held_micros).and_then(|n| n.checked_add(policy.reservation_micros)).ok_or(BudgetError::Unavailable)?;
            if used > policy.daily_limit_micros { return Err(BudgetError::Exhausted); }
            if wallet_enabled {
                let (balance, wallet_holds) = wallet::balance_and_held(&tx,&caller,&currency).map_err(|_| BudgetError::Unavailable)?;
                if i128::from(balance) - i128::from(wallet_holds) < i128::from(policy.reservation_micros) { return Err(BudgetError::WalletInsufficient); }
            }
            tx.execute("INSERT INTO budget_reservations (request_id,caller,currency,day_start,held_micros,state,actual_micros,wallet_enabled,subscription_id) VALUES (?1,?2,?3,?4,?5,'held',NULL,?6,?7)", params![request_id,caller,currency,start,hold,wallet_enabled,subscription_id]).map_err(|_| BudgetError::Unavailable)?;
            tx.commit().map_err(|_| BudgetError::Unavailable)
        }).await.map_err(|_| BudgetError::Unavailable)?
    }

    pub async fn budget_snapshot(
        &self,
        caller: &str,
        currency: &str,
        now: u64,
    ) -> Result<BudgetSnapshot, BudgetError> {
        if !valid_text(caller) || !valid_currency(currency) || self.failed.load(Ordering::Acquire) {
            return Err(BudgetError::Unavailable);
        }
        let start = day(now)?;
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| BudgetError::Unavailable)?;
            let tx = conn.transaction().map_err(|_| BudgetError::Unavailable)?;
            snapshot(&tx, &caller, &currency, start)
        })
        .await
        .map_err(|_| BudgetError::Unavailable)?
    }

    pub async fn reconcile(
        &self,
        request_id: &str,
        reference: &str,
        currency: &str,
        amount: u64,
    ) -> Result<Reconciled, BudgetError> {
        if !valid_text(request_id)
            || !valid_text(reference)
            || !valid_currency(currency)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(BudgetError::Unavailable);
        }
        let amount_i64 = integer(amount)?;
        let request_id = request_id.to_owned();
        let reference = reference.to_owned();
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| BudgetError::Unavailable)?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| BudgetError::Unavailable)?;
            let previous: Option<(String, String, i64)> = tx.query_row("SELECT request_id,currency,amount_micros FROM budget_reconciliations WHERE reference=?1", [&reference], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_| BudgetError::Unavailable)?;
            if let Some((old_request, old_currency, old_amount)) = previous {
                if old_request != request_id || old_currency != currency || old_amount != amount_i64 { return Err(BudgetError::Conflict); }
            } else {
                let row: Option<(String, String, String, i64)> = tx.query_row("SELECT currency,state,caller,wallet_enabled FROM budget_reservations WHERE request_id=?1", [&request_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(|_| BudgetError::Unavailable)?;
                let Some((stored_currency, state, caller, wallet_enabled)) = row else { return Err(BudgetError::NotFound); };
                if stored_currency != currency || state != "held" { return Err(BudgetError::Conflict); }
                if wallet_enabled == 1 {
                    let now = unix_now()?;
                    wallet::append(&tx, Posting {
                        caller: &caller, currency: &currency, kind: "usage", reference: &request_id,
                        delta_micros: -amount_i64, now, protect_held: false,
                    }).map_err(|_| BudgetError::Unavailable)?;
                } else if wallet_enabled != 0 { return Err(BudgetError::Unavailable); }
                tx.execute("INSERT INTO budget_reconciliations(reference,request_id,currency,amount_micros) VALUES (?1,?2,?3,?4)", params![reference,request_id,currency,amount_i64]).map_err(|_| BudgetError::Unavailable)?;
                tx.execute("UPDATE budget_reservations SET state='settled',actual_micros=?2 WHERE request_id=?1 AND state='held'", params![request_id,amount_i64]).map_err(|_| BudgetError::Unavailable)?;
            }
            tx.commit().map_err(|_| BudgetError::Unavailable)?;
            Ok(Reconciled { request_id, reference, currency, amount_micros: amount })
        }).await.map_err(|_| BudgetError::Unavailable)?
    }
}

fn unix_now() -> Result<u64, BudgetError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|v| v.as_secs())
        .map_err(|_| BudgetError::Unavailable)
}

pub(super) fn finish(tx: &Transaction<'_>, row: &UsageRecord) -> Result<(), ()> {
    let existing: Option<(String, String, String, i64)> = tx
        .query_row(
            "SELECT caller,currency,state,wallet_enabled FROM budget_reservations WHERE request_id=?1",
            [&row.request_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(|_| ())?;
    let Some((caller, currency, state, wallet_enabled)) = existing else {
        return Ok(());
    };
    if caller != row.caller || !matches!(wallet_enabled, 0 | 1) {
        return Err(());
    }
    if state == "settled" || state == "released" {
        return Ok(());
    }
    if state != "held" {
        return Err(());
    }
    if row.outcome == "response_cache_hit" {
        if row.status != 200
            || row.attempts.iter().any(|attempt| attempt.dispatched)
            || row.currency.as_deref() != Some(currency.as_str())
            || row.charge.as_ref().and_then(|quote| quote.amount_micros) != Some(0)
        {
            return Err(());
        }
        // This is a completed logical request, so it consumes a subscription
        // request while releasing the monetary hold without a wallet posting.
        tx.execute(
            "UPDATE budget_reservations SET state='settled',actual_micros=0 WHERE request_id=?1 AND state='held'",
            [&row.request_id],
        )
        .map_err(|_| ())?;
    } else if !row.attempts.iter().any(|attempt| attempt.dispatched) {
        tx.execute(
            "UPDATE budget_reservations SET state='released' WHERE request_id=?1 AND state='held'",
            [&row.request_id],
        )
        .map_err(|_| ())?;
    } else if let Some(amount) = row
        .charge
        .as_ref()
        .and_then(|quote| quote.amount_micros)
        .and_then(|amount| i64::try_from(amount).ok())
    {
        if row.currency.as_deref() != Some(currency.as_str()) {
            return Err(());
        }
        if wallet_enabled == 1 {
            wallet::append(
                tx,
                Posting {
                    caller: &caller,
                    currency: &currency,
                    kind: "usage",
                    reference: &row.request_id,
                    delta_micros: -amount,
                    now: unix_now().map_err(|_| ())?,
                    protect_held: false,
                },
            )
            .map_err(|_| ())?;
        }
        tx.execute("UPDATE budget_reservations SET state='settled',actual_micros=?2 WHERE request_id=?1 AND state='held'", params![row.request_id,amount]).map_err(|_| ())?;
    }
    Ok(())
}
