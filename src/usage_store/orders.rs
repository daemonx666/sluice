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
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug, Serialize)]
pub struct WalletOrder {
    pub id: String,
    pub amount_micros: u64,
    pub currency: String,
    pub state: String,
    pub checkout_url: Option<String>,
    pub created_at: u64,
    pub updated_at: u64,
    #[serde(skip)]
    caller: String,
    #[serde(skip)]
    provider_session: Option<String>,
    #[serde(skip)]
    payment_intent: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderError {
    Conflict,
    NotFound,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckoutState {
    Paid,
    Expired,
}

pub struct CheckoutUpdate {
    pub event_id: String,
    pub order_id: String,
    pub session_id: String,
    pub payment_intent: Option<String>,
    pub amount_micros: u64,
    pub state: CheckoutState,
    pub now: u64,
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE wallet_orders (
        id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, idempotency_hash TEXT NOT NULL,
        amount_micros INTEGER NOT NULL, currency TEXT NOT NULL, state TEXT NOT NULL,
        provider_session TEXT UNIQUE, payment_intent TEXT UNIQUE, checkout_url TEXT,
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE(caller,idempotency_hash)
    );
    CREATE INDEX wallet_orders_caller ON wallet_orders(caller,created_at DESC);
    CREATE TABLE wallet_checkout_events (
        event_id TEXT PRIMARY KEY NOT NULL, order_id TEXT NOT NULL REFERENCES wallet_orders(id),
        session_id TEXT NOT NULL, payment_intent TEXT, amount_micros INTEGER NOT NULL,
        state TEXT NOT NULL, received_at INTEGER NOT NULL
    );",
    )
}

fn valid_text(s: &str, limit: usize) -> bool {
    !s.is_empty() && s.len() <= limit && s.trim() == s && !s.chars().any(char::is_control)
}
fn positive(value: u64) -> Result<i64, OrderError> {
    if value == 0 {
        return Err(OrderError::Unavailable);
    }
    i64::try_from(value).map_err(|_| OrderError::Unavailable)
}
fn timestamp(value: u64) -> Result<i64, OrderError> {
    i64::try_from(value).map_err(|_| OrderError::Unavailable)
}
fn now() -> Result<i64, OrderError> {
    timestamp(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| OrderError::Unavailable)?
            .as_secs(),
    )
}
fn idempotency_hash(value: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"sluice-wallet-order-v1");
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
    let mut result = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut result, "{byte:02x}").expect("format hash");
    }
    result
}
fn db_error(error: rusqlite::Error) -> OrderError {
    match error {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            OrderError::Conflict
        }
        _ => OrderError::Unavailable,
    }
}
fn order_row(row: &Row<'_>) -> rusqlite::Result<WalletOrder> {
    let amount: i64 = row.get(1)?;
    let created: i64 = row.get(5)?;
    let updated: i64 = row.get(6)?;
    let state: String = row.get(3)?;
    let currency: String = row.get(2)?;
    let provider_session: Option<String> = row.get(8)?;
    let payment_intent: Option<String> = row.get(9)?;
    if amount <= 0
        || created < 0
        || updated < 0
        || currency != "USD"
        || !matches!(
            state.as_str(),
            "draft" | "checkout_open" | "paid" | "expired"
        )
        || (state != "draft" && provider_session.is_none())
        || (state == "paid" && payment_intent.is_none())
        || provider_session
            .as_ref()
            .is_some_and(|s| !valid_text(s, 256))
        || payment_intent.as_ref().is_some_and(|s| !valid_text(s, 256))
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(WalletOrder {
        id: row.get(0)?,
        amount_micros: amount as u64,
        currency,
        state,
        checkout_url: row.get(4)?,
        created_at: created as u64,
        updated_at: updated as u64,
        caller: row.get(7)?,
        provider_session,
        payment_intent,
    })
}
const SELECT: &str = "SELECT id,amount_micros,currency,state,checkout_url,created_at,updated_at,caller,provider_session,payment_intent FROM wallet_orders";

impl Store {
    pub async fn start_order(
        &self,
        caller: &str,
        amount_micros: u64,
        idem: &str,
        now: u64,
    ) -> Result<WalletOrder, OrderError> {
        if !valid_text(caller, 256) || !valid_text(idem, 256) || self.failed.load(Ordering::Acquire)
        {
            return Err(OrderError::Unavailable);
        }
        let amount = positive(amount_micros)?;
        let now = timestamp(now)?;
        let idem = idempotency_hash(idem);
        let caller = caller.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| OrderError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| OrderError::Unavailable)?;
            let existing=tx.query_row(&format!("{SELECT} WHERE caller=?1 AND idempotency_hash=?2"), params![caller,idem], order_row).optional().map_err(|_| OrderError::Unavailable)?;
            if let Some(order)=existing {
                if order.amount_micros != amount_micros { return Err(OrderError::Conflict); }
                return Ok(order);
            }
            let id=uuid::Uuid::new_v4().to_string();
            tx.execute("INSERT INTO wallet_orders(id,caller,idempotency_hash,amount_micros,currency,state,created_at,updated_at) VALUES (?1,?2,?3,?4,'USD','draft',?5,?5)",params![id,caller,idem,amount,now]).map_err(db_error)?;
            let order=tx.query_row(&format!("{SELECT} WHERE id=?1"), [&id], order_row).map_err(|_| OrderError::Unavailable)?;
            tx.commit().map_err(|_| OrderError::Unavailable)?;
            Ok(order)
        }).await.map_err(|_| OrderError::Unavailable)?
    }

    pub async fn order(&self, caller: &str, id: &str) -> Result<WalletOrder, OrderError> {
        if !valid_text(caller, 256) || !valid_text(id, 256) || self.failed.load(Ordering::Acquire) {
            return Err(OrderError::Unavailable);
        }
        let caller = caller.to_owned();
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| OrderError::Unavailable)?;
            conn.query_row(
                &format!("{SELECT} WHERE caller=?1 AND id=?2"),
                params![caller, id],
                order_row,
            )
            .optional()
            .map_err(|_| OrderError::Unavailable)?
            .ok_or(OrderError::NotFound)
        })
        .await
        .map_err(|_| OrderError::Unavailable)?
    }

    pub async fn attach_checkout(
        &self,
        caller: &str,
        id: &str,
        provider_session: &str,
        checkout_url: &str,
    ) -> Result<WalletOrder, OrderError> {
        if !valid_text(caller, 256)
            || !valid_text(id, 256)
            || !valid_text(provider_session, 256)
            || !valid_text(checkout_url, 4096)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(OrderError::Unavailable);
        }
        let url = reqwest::Url::parse(checkout_url).map_err(|_| OrderError::Unavailable)?;
        if url.scheme() != "https"
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(OrderError::Unavailable);
        }
        let caller = caller.to_owned();
        let id = id.to_owned();
        let session = provider_session.to_owned();
        let checkout_url = checkout_url.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| OrderError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| OrderError::Unavailable)?;
            let order=tx.query_row(&format!("{SELECT} WHERE caller=?1 AND id=?2"),params![caller,id],order_row).optional().map_err(|_| OrderError::Unavailable)?.ok_or(OrderError::NotFound)?;
            if order.provider_session.as_ref().is_some_and(|old| old != &session) || order.checkout_url.as_ref().is_some_and(|old| old != &checkout_url) { return Err(OrderError::Conflict); }
            if matches!(order.state.as_str(), "paid" | "expired") {
                return Ok(order);
            }
            let updated=now()?;
            tx.execute("UPDATE wallet_orders SET provider_session=?2,checkout_url=?3,state='checkout_open',updated_at=?4 WHERE id=?1",params![id,session,checkout_url,updated]).map_err(db_error)?;
            let order=tx.query_row(&format!("{SELECT} WHERE id=?1"), [&id],order_row).map_err(|_| OrderError::Unavailable)?;
            tx.commit().map_err(|_| OrderError::Unavailable)?;
            Ok(order)
        }).await.map_err(|_| OrderError::Unavailable)?
    }

    pub async fn record_checkout(
        &self,
        event: CheckoutUpdate,
        referral: Option<&super::referrals::ReferralConfig>,
    ) -> Result<(), OrderError> {
        if !valid_text(&event.event_id, 256)
            || !valid_text(&event.order_id, 256)
            || !valid_text(&event.session_id, 256)
            || event
                .payment_intent
                .as_ref()
                .is_some_and(|id| !valid_text(id, 256))
            || (event.state == CheckoutState::Paid && event.payment_intent.is_none())
            || self.failed.load(Ordering::Acquire)
        {
            return Err(OrderError::Unavailable);
        }
        let amount = positive(event.amount_micros)?;
        let now = timestamp(event.now)?;
        let event_state = match event.state {
            CheckoutState::Paid => "paid",
            CheckoutState::Expired => "expired",
        };
        let connection = Arc::clone(&self.connection);
        let referral = referral.cloned();
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| OrderError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| OrderError::Unavailable)?;
            let previous: Option<(String,String,Option<String>,i64,String)>=tx.query_row(
                "SELECT order_id,session_id,payment_intent,amount_micros,state FROM wallet_checkout_events WHERE event_id=?1",
                [&event.event_id], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))
            ).optional().map_err(|_| OrderError::Unavailable)?;
            if let Some((order,session,intent,old_amount,state))=previous {
                if order != event.order_id || session != event.session_id || intent != event.payment_intent || old_amount != amount || state != event_state { return Err(OrderError::Conflict); }
                return Ok(());
            }
            let order=tx.query_row(&format!("{SELECT} WHERE id=?1"),[&event.order_id],order_row).optional().map_err(|_| OrderError::Unavailable)?.ok_or(OrderError::NotFound)?;
            if order.amount_micros != event.amount_micros || order.currency != "USD"
                || order.provider_session.as_ref().is_some_and(|id| id != &event.session_id)
                || (event.state == CheckoutState::Paid && order.payment_intent.as_ref().is_some_and(|id| Some(id) != event.payment_intent.as_ref()))
                || (event.state == CheckoutState::Expired && event.payment_intent.as_ref().zip(order.payment_intent.as_ref()).is_some_and(|(a,b)| a != b)) {
                return Err(OrderError::Conflict);
            }
            if event.state == CheckoutState::Paid {
                wallet::append(&tx,Posting { caller:&order.caller, currency:"USD", kind:"payment", reference:&order.id, delta_micros:amount, now:event.now, protect_held:false })
                    .map_err(|e| match e {WalletError::Conflict=>OrderError::Conflict,_=>OrderError::Unavailable})?;
            }
            let state=if order.state == "paid" || event.state == CheckoutState::Paid { "paid" } else { "expired" };
            let intent=if event.state == CheckoutState::Paid { event.payment_intent.as_deref() } else { order.payment_intent.as_deref() };
            tx.execute("UPDATE wallet_orders SET provider_session=?2,payment_intent=?3,state=?4,updated_at=?5,checkout_url=NULL WHERE id=?1",params![event.order_id,event.session_id,intent,state,now]).map_err(db_error)?;
            if event.state == CheckoutState::Paid && order.state != "paid"
                && let Some(config) = &referral
            {
                super::referrals::award(&tx,&event.order_id,config,event.now).map_err(|_| OrderError::Unavailable)?;
            }
            tx.execute("INSERT INTO wallet_checkout_events(event_id,order_id,session_id,payment_intent,amount_micros,state,received_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![event.event_id,event.order_id,event.session_id,event.payment_intent,amount,event_state,now]).map_err(db_error)?;
            tx.commit().map_err(|_| OrderError::Unavailable)
        }).await.map_err(|_| OrderError::Unavailable)?
    }
}
