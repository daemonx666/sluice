use super::database::{Queries, Row};
use super::{
    Store,
    wallet::{self, Posting, WalletError},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    sync::{Arc, atomic::Ordering},
};

#[derive(Clone, Debug, Serialize)]
pub struct Refund {
    pub id: String,
    pub order_id: String,
    pub amount_micros: u64,
    pub currency: String,
    pub state: String,
    pub created_at: u64,
    pub updated_at: u64,
    #[serde(skip)]
    pub payment_intent: String,
    #[serde(skip)]
    pub provider_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefundError {
    NotFound,
    Conflict,
    Insufficient,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefundState {
    Pending,
    Succeeded,
    Failed,
}

pub struct RefundUpdate {
    pub refund_id: String,
    pub provider_id: String,
    pub payment_intent: String,
    pub amount_micros: u64,
    pub state: RefundState,
    pub observed_at: u64,
    pub event_at: Option<u64>,
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE wallet_refunds (
        id TEXT PRIMARY KEY NOT NULL, order_id TEXT NOT NULL REFERENCES wallet_orders(id),
        caller TEXT NOT NULL, idempotency_hash TEXT NOT NULL, amount_micros INTEGER NOT NULL,
        currency TEXT NOT NULL, state TEXT NOT NULL, payment_intent TEXT NOT NULL,
        provider_id TEXT UNIQUE, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
        event_at INTEGER, UNIQUE(order_id,idempotency_hash)
    );
    CREATE INDEX wallet_refunds_order ON wallet_refunds(order_id,state);",
    )
}

fn valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn amount(value: u64) -> Result<i64, RefundError> {
    if value == 0 || !value.is_multiple_of(10_000) {
        return Err(RefundError::Unavailable);
    }
    i64::try_from(value).map_err(|_| RefundError::Unavailable)
}
fn timestamp(value: u64) -> Result<i64, RefundError> {
    i64::try_from(value).map_err(|_| RefundError::Unavailable)
}
fn digest(value: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"sluice-wallet-refund-v1");
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
    let mut output = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut output, "{byte:02x}").expect("format hash");
    }
    output
}
fn db_error(error: rusqlite::Error) -> RefundError {
    match error {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            RefundError::Conflict
        }
        _ => RefundError::Unavailable,
    }
}
fn wallet_error(error: WalletError) -> RefundError {
    match error {
        WalletError::Insufficient => RefundError::Insufficient,
        WalletError::Conflict => RefundError::Conflict,
        WalletError::Unavailable => RefundError::Unavailable,
    }
}

struct Stored {
    refund: Refund,
    caller: String,
    event_at: Option<i64>,
}
const SELECT: &str = "SELECT id,order_id,amount_micros,currency,state,created_at,updated_at,payment_intent,provider_id,caller,event_at FROM wallet_refunds";
fn row(r: &Row<'_>) -> rusqlite::Result<Stored> {
    let amount: i64 = r.get(2)?;
    let created: i64 = r.get(5)?;
    let updated: i64 = r.get(6)?;
    let state: String = r.get(4)?;
    let currency: String = r.get(3)?;
    let payment_intent: String = r.get(7)?;
    let provider_id: Option<String> = r.get(8)?;
    let event_at: Option<i64> = r.get(10)?;
    if amount <= 0
        || !amount.cast_unsigned().is_multiple_of(10_000)
        || created < 0
        || updated < 0
        || currency != "USD"
        || !matches!(state.as_str(), "draft" | "pending" | "succeeded" | "failed")
        || !valid(&payment_intent)
        || provider_id.as_ref().is_some_and(|id| !valid(id))
        || (state != "draft" && provider_id.is_none())
        || event_at.is_some_and(|t| t < 0)
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(Stored {
        refund: Refund {
            id: r.get(0)?,
            order_id: r.get(1)?,
            amount_micros: amount as u64,
            currency,
            state,
            created_at: created as u64,
            updated_at: updated as u64,
            payment_intent,
            provider_id,
        },
        caller: r.get(9)?,
        event_at,
    })
}

impl Store {
    pub async fn start_refund(
        &self,
        order_id: &str,
        amount_micros: u64,
        idem: &str,
        now: u64,
    ) -> Result<Refund, RefundError> {
        if !valid(order_id) || !valid(idem) || self.failed.load(Ordering::Acquire) {
            return Err(RefundError::Unavailable);
        }
        let quantity = amount(amount_micros)?;
        let timestamp = timestamp(now)?;
        let idem = digest(idem);
        let order_id = order_id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| RefundError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| RefundError::Unavailable)?;
            let existing=tx.query_row(&format!("{SELECT} WHERE order_id=?1 AND idempotency_hash=?2"),params![order_id,idem],row).optional().map_err(|_| RefundError::Unavailable)?;
            if let Some(existing)=existing {
                if existing.refund.amount_micros != amount_micros { return Err(RefundError::Conflict); }
                return Ok(existing.refund);
            }
            let order: Option<(String,i64,String,String,Option<String>)>=tx.query_row(
                "SELECT caller,amount_micros,currency,state,payment_intent FROM wallet_orders WHERE id=?1",
                [&order_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))
            ).optional().map_err(|_| RefundError::Unavailable)?;
            let Some((caller, order_amount, currency, state, payment_intent))=order else { return Err(RefundError::NotFound); };
            let payment_intent=payment_intent.filter(|v|valid(v)).ok_or(RefundError::Conflict)?;
            if state != "paid" || currency != "USD" || order_amount <= 0 { return Err(RefundError::Conflict); }
            let invalid: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wallet_refunds WHERE order_id=?1 AND (state NOT IN ('draft','pending','succeeded','failed') OR amount_micros<=0 OR currency!='USD'))",[&order_id],|r|r.get(0)).map_err(|_| RefundError::Unavailable)?;
            if invalid { return Err(RefundError::Unavailable); }
            let reserved: i64=tx.query_row("SELECT CAST(COALESCE(SUM(amount_micros),0) AS BIGINT) FROM wallet_refunds WHERE order_id=?1 AND state IN ('draft','pending','succeeded')",[&order_id],|r|r.get(0)).map_err(|_| RefundError::Unavailable)?;
            if reserved.checked_add(quantity).is_none_or(|total|total>order_amount) { return Err(RefundError::Conflict); }
            let id=uuid::Uuid::new_v4().to_string();
            wallet::append(&tx,Posting {caller:&caller,currency:"USD",kind:"refund_hold",reference:&id,delta_micros:-quantity,now,protect_held:true}).map_err(wallet_error)?;
            tx.execute("INSERT INTO wallet_refunds(id,order_id,caller,idempotency_hash,amount_micros,currency,state,payment_intent,created_at,updated_at) VALUES (?1,?2,?3,?4,?5,'USD','draft',?6,?7,?7)",params![id,order_id,caller,idem,quantity,payment_intent,timestamp]).map_err(db_error)?;
            let refund=tx.query_row(&format!("{SELECT} WHERE id=?1"),[&id],row).map_err(|_| RefundError::Unavailable)?.refund;
            tx.commit().map_err(|_| RefundError::Unavailable)?;
            Ok(refund)
        }).await.map_err(|_| RefundError::Unavailable)?
    }

    pub async fn refund(&self, order_id: &str, refund_id: &str) -> Result<Refund, RefundError> {
        if !valid(order_id) || !valid(refund_id) || self.failed.load(Ordering::Acquire) {
            return Err(RefundError::Unavailable);
        }
        let order_id = order_id.to_owned();
        let refund_id = refund_id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| RefundError::Unavailable)?;
            Ok(conn
                .query_row(
                    &format!("{SELECT} WHERE order_id=?1 AND id=?2"),
                    params![order_id, refund_id],
                    row,
                )
                .optional()
                .map_err(|_| RefundError::Unavailable)?
                .ok_or(RefundError::NotFound)?
                .refund)
        })
        .await
        .map_err(|_| RefundError::Unavailable)?
    }

    pub async fn record_refund(&self, update: RefundUpdate) -> Result<Refund, RefundError> {
        if !valid(&update.refund_id)
            || !valid(&update.provider_id)
            || !valid(&update.payment_intent)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(RefundError::Unavailable);
        }
        let quantity = amount(update.amount_micros)?;
        let observed = timestamp(update.observed_at)?;
        let event_at = update.event_at.map(timestamp).transpose()?;
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| RefundError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| RefundError::Unavailable)?;
            let existing=tx.query_row(&format!("{SELECT} WHERE id=?1"),[&update.refund_id],row).optional().map_err(|_| RefundError::Unavailable)?.ok_or(RefundError::NotFound)?;
            if existing.refund.amount_micros != update.amount_micros || existing.refund.payment_intent != update.payment_intent
                || existing.refund.provider_id.as_ref().is_some_and(|id| id != &update.provider_id) { return Err(RefundError::Conflict); }
            let new_state = match update.state {
                RefundState::Pending => "pending",
                RefundState::Succeeded => "succeeded",
                RefundState::Failed => "failed",
            };
            let current = existing.refund.state.as_str();
            // Stripe events can share a second. Keep the more conclusive state on ties.
            let priority = |state| match state {
                "failed" => 3,
                "succeeded" => 2,
                "pending" => 1,
                _ => 0,
            };
            if existing.event_at.is_some_and(|latest| {
                event_at.is_none_or(|incoming| {
                    incoming < latest || (incoming == latest && priority(new_state) <= priority(current))
                })
            }) {
                return Ok(existing.refund);
            }
            if current == "failed" {
                return if new_state == "succeeded" {
                    Err(RefundError::Conflict)
                } else {
                    Ok(existing.refund)
                };
            }
            if current == "succeeded" && (new_state == "pending" || event_at.is_none()) {
                return Ok(existing.refund);
            }
            if new_state == "failed" {
                wallet::append(&tx, Posting {
                    caller: &existing.caller, currency: "USD", kind: "refund_release",
                    reference: &existing.refund.id, delta_micros: quantity, now: update.observed_at,
                    protect_held: false,
                }).map_err(wallet_error)?;
            }
            tx.execute(
                "UPDATE wallet_refunds SET provider_id=?2,state=?3,event_at=?4,updated_at=?5 WHERE id=?1",
                params![update.refund_id, update.provider_id, new_state, event_at, observed],
            ).map_err(db_error)?;
            super::referrals::reconcile(&tx,&existing.refund.order_id,&existing.refund.id,update.observed_at).map_err(|_| RefundError::Unavailable)?;
            let refund=tx.query_row(&format!("{SELECT} WHERE id=?1"),[&update.refund_id],row).map_err(|_| RefundError::Unavailable)?.refund;
            tx.commit().map_err(|_| RefundError::Unavailable)?;
            Ok(refund)
        }).await.map_err(|_| RefundError::Unavailable)?
    }
}
