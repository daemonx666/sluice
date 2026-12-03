use super::database::{Queries, Row, Transaction};
use super::{
    Store,
    wallet::{self, Posting, WalletError},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    sync::{Arc, atomic::Ordering},
};

const MAX_DURATION: u64 = 315_360_000;
const MAX_ALIASES: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub price_micros: u64,
    pub duration_secs: u64,
    pub model_aliases: BTreeSet<String>,
    pub max_requests: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionConfig {
    pub required_callers: BTreeSet<String>,
    pub plans: BTreeMap<String, Plan>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionError {
    Conflict,
    Insufficient,
    Unavailable,
}
#[derive(Clone, Debug, Serialize)]
pub struct Subscription {
    pub id: String,
    pub plan: String,
    pub price_micros: u64,
    pub currency: String,
    pub starts_at: u64,
    pub ends_at: u64,
    pub model_aliases: BTreeSet<String>,
    pub max_requests: u64,
    pub used_requests: u64,
    pub status: String,
}

fn valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn valid_currency(value: &str) -> bool {
    value.len() == 3 && value.bytes().all(|b| b.is_ascii_uppercase())
}
fn valid_plan(plan: &Plan) -> bool {
    plan.duration_secs > 0
        && plan.duration_secs <= MAX_DURATION
        && plan.max_requests > 0
        && plan.max_requests <= i64::MAX as u64
        && plan.price_micros <= i64::MAX as u64
        && !plan.model_aliases.is_empty()
        && plan.model_aliases.len() <= MAX_ALIASES
        && plan.model_aliases.iter().all(|alias| valid(alias))
}
impl SubscriptionConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.plans.is_empty()
            || self.plans.len() > 1024
            || self.required_callers.iter().any(|v| !valid(v))
            || self
                .plans
                .iter()
                .any(|(id, plan)| !valid(id) || !valid_plan(plan))
        {
            return Err("invalid subscription configuration".into());
        }
        Ok(())
    }
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE wallet_subscriptions (
        id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, currency TEXT NOT NULL, plan_id TEXT NOT NULL,
        idempotency_hash TEXT NOT NULL, price_micros INTEGER NOT NULL, starts_at INTEGER NOT NULL,
        ends_at INTEGER NOT NULL, model_aliases_json TEXT NOT NULL, max_requests INTEGER NOT NULL,
        created_at INTEGER NOT NULL, UNIQUE(caller,idempotency_hash)
    );
    CREATE INDEX wallet_subscriptions_active ON wallet_subscriptions(caller,currency,starts_at,ends_at);
    ALTER TABLE budget_reservations ADD COLUMN subscription_id TEXT REFERENCES wallet_subscriptions(id);
    CREATE INDEX budget_subscription_requests ON budget_reservations(subscription_id,state);")
}
fn digest(value: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"sluice-subscription-v1");
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
    let mut result = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut result, "{byte:02x}").expect("format hash");
    }
    result
}
fn wallet_error(value: WalletError) -> SubscriptionError {
    match value {
        WalletError::Insufficient => SubscriptionError::Insufficient,
        WalletError::Conflict => SubscriptionError::Conflict,
        WalletError::Unavailable => SubscriptionError::Unavailable,
    }
}
fn db_error(value: rusqlite::Error) -> SubscriptionError {
    match value {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            SubscriptionError::Conflict
        }
        _ => SubscriptionError::Unavailable,
    }
}
const SELECT: &str = "SELECT s.id,s.plan_id,s.price_micros,s.currency,s.starts_at,s.ends_at,s.model_aliases_json,s.max_requests,(SELECT COUNT(*) FROM budget_reservations r WHERE r.subscription_id=s.id AND r.state IN ('held','settled')) FROM wallet_subscriptions s";
fn row(r: &Row<'_>, now: i64) -> rusqlite::Result<Subscription> {
    let price: i64 = r.get(2)?;
    let starts: i64 = r.get(4)?;
    let ends: i64 = r.get(5)?;
    let max: i64 = r.get(7)?;
    let used: i64 = r.get(8)?;
    let raw: String = r.get(6)?;
    let currency: String = r.get(3)?;
    let aliases: BTreeSet<String> = serde_json::from_str(&raw).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(6, rusqlite::types::Type::Text, Box::new(error))
    })?;
    if price < 0
        || starts < 0
        || ends <= starts
        || max <= 0
        || used < 0
        || used > max
        || !valid_currency(&currency)
        || aliases.is_empty()
        || aliases.len() > MAX_ALIASES
        || aliases.iter().any(|v| !valid(v))
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(Subscription {
        id: r.get(0)?,
        plan: r.get(1)?,
        price_micros: price as u64,
        currency,
        starts_at: starts as u64,
        ends_at: ends as u64,
        model_aliases: aliases,
        max_requests: max as u64,
        used_requests: used as u64,
        status: (if now < starts {
            "scheduled"
        } else if now >= ends {
            "expired"
        } else {
            "active"
        })
        .into(),
    })
}

pub(super) fn authorize(
    tx: &Transaction<'_>,
    caller: &str,
    currency: &str,
    alias: &str,
    now: i64,
) -> Result<String, super::budget::BudgetError> {
    use super::budget::BudgetError;
    if !valid(alias) {
        return Err(BudgetError::Unavailable);
    }
    let mut statement=tx.prepare(&format!("{SELECT} WHERE s.caller=?1 AND s.currency=?2 AND s.starts_at<=?3 AND s.ends_at>?3 ORDER BY s.starts_at,s.id LIMIT 2")).map_err(|_| BudgetError::Unavailable)?;
    let found = statement
        .query_map(params![caller, currency, now], |r| row(r, now))
        .map_err(|_| BudgetError::Unavailable)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| BudgetError::Unavailable)?;
    if found.len() > 1 {
        return Err(BudgetError::Unavailable);
    }
    let subscription = found
        .into_iter()
        .next()
        .ok_or(BudgetError::SubscriptionRequired)?;
    if !subscription.model_aliases.contains(alias) {
        return Err(BudgetError::SubscriptionModelDenied);
    }
    if subscription.used_requests >= subscription.max_requests {
        return Err(BudgetError::SubscriptionQuota);
    }
    Ok(subscription.id)
}

impl Store {
    pub async fn purchase_subscription(
        &self,
        caller: &str,
        currency: &str,
        plan_id: &str,
        plan: &Plan,
        idem: &str,
        now: u64,
    ) -> Result<Subscription, SubscriptionError> {
        if !valid(caller)
            || !valid_currency(currency)
            || !valid(plan_id)
            || !valid(idem)
            || !valid_plan(plan)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(SubscriptionError::Unavailable);
        }
        let now = i64::try_from(now).map_err(|_| SubscriptionError::Unavailable)?;
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let plan_id = plan_id.to_owned();
        let plan = plan.clone();
        let idem = digest(idem);
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| SubscriptionError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_| SubscriptionError::Unavailable)?;
            let existing=tx.query_row(&format!("{SELECT} WHERE s.caller=?1 AND s.idempotency_hash=?2"),params![caller,idem],|r|row(r,now)).optional().map_err(|_| SubscriptionError::Unavailable)?;
            if let Some(existing)=existing {
                if existing.plan!=plan_id || existing.currency!=currency { return Err(SubscriptionError::Conflict); }
                return Ok(existing);
            }
            let last:Option<i64>=tx.query_row("SELECT MAX(ends_at) FROM wallet_subscriptions WHERE caller=?1 AND currency=?2 AND ends_at>?3",params![caller,currency,now],|r|r.get(0)).map_err(|_| SubscriptionError::Unavailable)?;
            let starts=last.unwrap_or(now).max(now);
            let ends=starts.checked_add(plan.duration_secs as i64).ok_or(SubscriptionError::Unavailable)?;
            let id=uuid::Uuid::new_v4().to_string();
            wallet::append(&tx,Posting {caller:&caller,currency:&currency,kind:"subscription_purchase",reference:&id,delta_micros:-(plan.price_micros as i64),now:now as u64,protect_held:true}).map_err(wallet_error)?;
            let aliases=serde_json::to_string(&plan.model_aliases).map_err(|_| SubscriptionError::Unavailable)?;
            tx.execute("INSERT INTO wallet_subscriptions(id,caller,currency,plan_id,idempotency_hash,price_micros,starts_at,ends_at,model_aliases_json,max_requests,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",params![id,caller,currency,plan_id,idem,plan.price_micros as i64,starts,ends,aliases,plan.max_requests as i64,now]).map_err(db_error)?;
            let subscription=tx.query_row(&format!("{SELECT} WHERE s.id=?1"),[&id],|r|row(r,now)).map_err(|_| SubscriptionError::Unavailable)?;
            tx.commit().map_err(|_| SubscriptionError::Unavailable)?;
            Ok(subscription)
        }).await.map_err(|_| SubscriptionError::Unavailable)?
    }

    pub async fn subscriptions(
        &self,
        caller: &str,
        currency: &str,
        now: u64,
    ) -> Result<Vec<Subscription>, SubscriptionError> {
        if !valid(caller) || !valid_currency(currency) || self.failed.load(Ordering::Acquire) {
            return Err(SubscriptionError::Unavailable);
        }
        let now = i64::try_from(now).map_err(|_| SubscriptionError::Unavailable)?;
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn=connection.lock().map_err(|_| SubscriptionError::Unavailable)?;
            let mut stmt=conn.prepare(&format!("{SELECT} WHERE s.caller=?1 AND s.currency=?2 ORDER BY s.created_at DESC,s.id DESC LIMIT 100")).map_err(|_| SubscriptionError::Unavailable)?;
            let entries=stmt.query_map(params![caller,currency],|r|row(r,now)).map_err(|_| SubscriptionError::Unavailable)?.collect::<rusqlite::Result<Vec<_>>>().map_err(|_| SubscriptionError::Unavailable)?;
            Ok(entries)
        }).await.map_err(|_| SubscriptionError::Unavailable)?
    }
}
