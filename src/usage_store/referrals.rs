use super::database::{Queries, Transaction};
use super::{
    Store,
    wallet::{self, Posting},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::Ordering};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReferralConfig {
    pub reward_micros: u64,
    pub minimum_payment_micros: u64,
}
impl ReferralConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.reward_micros == 0
            || self.minimum_payment_micros == 0
            || self.reward_micros > i64::MAX as u64
            || self.minimum_payment_micros > i64::MAX as u64
        {
            return Err("invalid referral configuration".into());
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferralError {
    Invalid,
    Conflict,
    NotFound,
    Unavailable,
}
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ReferralStatus {
    pub code: Option<String>,
    pub bound: bool,
    pub referrals_count: u64,
    pub credited_count: u64,
    pub credited_micros: u64,
}
fn valid_text(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn currency(value: &str) -> bool {
    value.len() == 3 && value.bytes().all(|b| b.is_ascii_uppercase())
}
fn valid_code(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|v| v.to_string() == value)
}
fn db_error(e: rusqlite::Error) -> ReferralError {
    match e {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            ReferralError::Conflict
        }
        _ => ReferralError::Unavailable,
    }
}
pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE wallet_referral_codes (
        code TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, currency TEXT NOT NULL, UNIQUE(caller,currency)
    );
    CREATE TABLE wallet_referral_bindings (
        invitee TEXT PRIMARY KEY NOT NULL, inviter TEXT NOT NULL, currency TEXT NOT NULL,
        code TEXT NOT NULL REFERENCES wallet_referral_codes(code), bound_at INTEGER NOT NULL
    );
    CREATE INDEX wallet_referral_inviter ON wallet_referral_bindings(inviter,currency);
    CREATE TABLE wallet_referral_rewards (
        order_id TEXT PRIMARY KEY NOT NULL REFERENCES wallet_orders(id), invitee TEXT NOT NULL UNIQUE,
        inviter TEXT NOT NULL, currency TEXT NOT NULL, reward_micros INTEGER NOT NULL,
        minimum_payment_micros INTEGER NOT NULL, active INTEGER NOT NULL
    );
    CREATE INDEX wallet_referral_reward_inviter ON wallet_referral_rewards(inviter,currency,active);")
}
fn status(
    tx: &Transaction<'_>,
    caller: &str,
    currency: &str,
) -> Result<ReferralStatus, ReferralError> {
    let code = tx
        .query_row(
            "SELECT code FROM wallet_referral_codes WHERE caller=?1 AND currency=?2",
            params![caller, currency],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(|_| ReferralError::Unavailable)?;
    if code.as_ref().is_some_and(|v| !valid_code(v)) {
        return Err(ReferralError::Unavailable);
    }
    let bound:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wallet_referral_bindings WHERE invitee=?1 AND currency=?2)",params![caller,currency],|r|r.get(0)).map_err(|_|ReferralError::Unavailable)?;
    let count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM wallet_referral_bindings WHERE inviter=?1 AND currency=?2",
            params![caller, currency],
            |r| r.get(0),
        )
        .map_err(|_| ReferralError::Unavailable)?;
    let invalid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wallet_referral_rewards WHERE inviter=?1 AND currency=?2 AND (active NOT IN (0,1) OR reward_micros<=0 OR minimum_payment_micros<=0))",params![caller,currency],|r|r.get(0)).map_err(|_|ReferralError::Unavailable)?;
    if invalid {
        return Err(ReferralError::Unavailable);
    }
    let (credited,total):(i64,i64)=tx.query_row("SELECT COUNT(*),CAST(COALESCE(SUM(reward_micros),0) AS BIGINT) FROM wallet_referral_rewards WHERE inviter=?1 AND currency=?2 AND active=1",params![caller,currency],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|ReferralError::Unavailable)?;
    Ok(ReferralStatus {
        code,
        bound,
        referrals_count: u64::try_from(count).map_err(|_| ReferralError::Unavailable)?,
        credited_count: u64::try_from(credited).map_err(|_| ReferralError::Unavailable)?,
        credited_micros: u64::try_from(total).map_err(|_| ReferralError::Unavailable)?,
    })
}

impl Store {
    pub async fn referral_status(
        &self,
        caller: &str,
        currency: &str,
    ) -> Result<ReferralStatus, ReferralError> {
        if !valid_text(caller) || !self::currency(currency) {
            return Err(ReferralError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ReferralError::Unavailable);
        }
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| ReferralError::Unavailable)?;
            let tx = conn.transaction().map_err(|_| ReferralError::Unavailable)?;
            status(&tx, &caller, &currency)
        })
        .await
        .map_err(|_| ReferralError::Unavailable)?
    }
    pub async fn issue_referral_code(
        &self,
        caller: &str,
        currency: &str,
    ) -> Result<ReferralStatus, ReferralError> {
        if !valid_text(caller) || !self::currency(currency) {
            return Err(ReferralError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ReferralError::Unavailable);
        }
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|ReferralError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|ReferralError::Unavailable)?;
            let existing:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wallet_referral_codes WHERE caller=?1 AND currency=?2)",params![caller,currency],|r|r.get(0)).map_err(|_|ReferralError::Unavailable)?;
            if !existing {tx.execute("INSERT INTO wallet_referral_codes(code,caller,currency) VALUES (?1,?2,?3)",params![uuid::Uuid::new_v4().to_string(),caller,currency]).map_err(db_error)?;}
            let result=status(&tx,&caller,&currency)?;
            tx.commit().map_err(|_|ReferralError::Unavailable)?;
            Ok(result)
        }).await.map_err(|_|ReferralError::Unavailable)?
    }
    pub async fn bind_referral(
        &self,
        caller: &str,
        currency: &str,
        code: &str,
        now: u64,
    ) -> Result<ReferralStatus, ReferralError> {
        if !valid_text(caller) || !self::currency(currency) || !valid_code(code) {
            return Err(ReferralError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ReferralError::Unavailable);
        }
        let now = i64::try_from(now).map_err(|_| ReferralError::Invalid)?;
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let code = code.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|ReferralError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|ReferralError::Unavailable)?;
            let binding:Option<(String,String)>=tx.query_row("SELECT code,currency FROM wallet_referral_bindings WHERE invitee=?1",[&caller],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|ReferralError::Unavailable)?;
            if let Some((existing,stored_currency))=binding {
                if existing!=code || stored_currency!=currency {return Err(ReferralError::Conflict);}
                return status(&tx,&caller,&currency);
            }
            let inviter:Option<String>=tx.query_row("SELECT caller FROM wallet_referral_codes WHERE code=?1 AND currency=?2",params![code,currency],|r|r.get(0)).optional().map_err(|_|ReferralError::Unavailable)?;
            let inviter=inviter.ok_or(ReferralError::NotFound)?;
            if inviter==caller {return Err(ReferralError::Conflict);}
            // Even a draft may represent an externally created checkout with a lost response.
            let payment_possible:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wallet_orders WHERE caller=?1)",[&caller],|r|r.get(0)).map_err(|_|ReferralError::Unavailable)?;
            if payment_possible {return Err(ReferralError::Conflict);}
            tx.execute("INSERT INTO wallet_referral_bindings(invitee,inviter,currency,code,bound_at) VALUES (?1,?2,?3,?4,?5)",params![caller,inviter,currency,code,now]).map_err(db_error)?;
            let result=status(&tx,&caller,&currency)?;
            tx.commit().map_err(|_|ReferralError::Unavailable)?;
            Ok(result)
        }).await.map_err(|_|ReferralError::Unavailable)?
    }
}

fn net_payment(tx: &Transaction<'_>, order_id: &str) -> Result<(String, String, i64), ()> {
    let (caller, currency, gross, state): (String, String, i64, String) = tx
        .query_row(
            "SELECT caller,currency,amount_micros,state FROM wallet_orders WHERE id=?1",
            [order_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .map_err(|_| ())?;
    if !valid_text(&caller) || !self::currency(&currency) || gross <= 0 || state != "paid" {
        return Err(());
    }
    let invalid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wallet_refunds WHERE order_id=?1 AND (state NOT IN ('draft','pending','succeeded','failed') OR amount_micros<=0 OR currency!=?2))",params![order_id,currency],|r|r.get(0)).map_err(|_|())?;
    if invalid {
        return Err(());
    }
    let refunded:i64=tx.query_row("SELECT CAST(COALESCE(SUM(amount_micros),0) AS BIGINT) FROM wallet_refunds WHERE order_id=?1 AND state='succeeded'",[order_id],|r|r.get(0)).map_err(|_|())?;
    let net = gross.checked_sub(refunded).filter(|v| *v >= 0).ok_or(())?;
    Ok((caller, currency, net))
}

pub(super) fn award(
    tx: &Transaction<'_>,
    order_id: &str,
    config: &ReferralConfig,
    now: u64,
) -> Result<(), ()> {
    config.validate().map_err(|_| ())?;
    let (invitee, currency, net) = net_payment(tx, order_id)?;
    let inviter: Option<String> = tx
        .query_row(
            "SELECT inviter FROM wallet_referral_bindings WHERE invitee=?1 AND currency=?2",
            params![invitee, currency],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| ())?;
    let Some(inviter) = inviter else {
        return Ok(());
    };
    if net < config.minimum_payment_micros as i64 {
        return Ok(());
    }
    let exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM wallet_referral_rewards WHERE invitee=?1)",
            [&invitee],
            |r| r.get(0),
        )
        .map_err(|_| ())?;
    if exists {
        return Ok(());
    }
    wallet::append(
        tx,
        Posting {
            caller: &inviter,
            currency: &currency,
            kind: "referral_credit",
            reference: order_id,
            delta_micros: config.reward_micros as i64,
            now,
            protect_held: false,
        },
    )
    .map_err(|_| ())?;
    tx.execute("INSERT INTO wallet_referral_rewards(order_id,invitee,inviter,currency,reward_micros,minimum_payment_micros,active) VALUES (?1,?2,?3,?4,?5,?6,1)",params![order_id,invitee,inviter,currency,config.reward_micros as i64,config.minimum_payment_micros as i64]).map_err(|_|())?;
    Ok(())
}

pub(super) fn reconcile(
    tx: &Transaction<'_>,
    order_id: &str,
    refund_id: &str,
    now: u64,
) -> Result<(), ()> {
    let reward:Option<(String,String,i64,i64,i64)>=tx.query_row("SELECT inviter,currency,reward_micros,minimum_payment_micros,active FROM wallet_referral_rewards WHERE order_id=?1",[order_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(|_|())?;
    let Some((inviter, currency, reward, minimum, active)) = reward else {
        return Ok(());
    };
    if reward <= 0 || minimum <= 0 || !matches!(active, 0 | 1) {
        return Err(());
    }
    let (_, order_currency, net) = net_payment(tx, order_id)?;
    if currency != order_currency {
        return Err(());
    }
    let should_be_active = net >= minimum;
    if should_be_active != (active == 1) {
        let (kind, delta) = if should_be_active {
            ("referral_restore", reward)
        } else {
            ("referral_reverse", -reward)
        };
        wallet::append(
            tx,
            Posting {
                caller: &inviter,
                currency: &currency,
                kind,
                reference: refund_id,
                delta_micros: delta,
                now,
                protect_held: false,
            },
        )
        .map_err(|_| ())?;
        tx.execute(
            "UPDATE wallet_referral_rewards SET active=?2 WHERE order_id=?1",
            params![order_id, should_be_active],
        )
        .map_err(|_| ())?;
    }
    Ok(())
}
