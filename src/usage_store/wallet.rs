use super::Store;
use super::database::{Queries, Row, Transaction};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fmt::Write,
    sync::{Arc, atomic::Ordering},
};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WalletConfig {
    /// Configured callers with a wallet. Relay users always have one, so a
    /// relay deployment may leave this empty; `Config::validate` checks that.
    #[serde(default)]
    pub callers: BTreeSet<String>,
    pub daily_checkin_micros: Option<i64>,
}

impl WalletConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.callers.iter().any(|caller| !valid_text(caller))
            || self.daily_checkin_micros.is_some_and(|amount| amount <= 0)
        {
            return Err("invalid wallet callers".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalletError {
    Insufficient,
    Conflict,
    Unavailable,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct WalletEntry {
    pub caller: String,
    pub currency: String,
    pub kind: String,
    pub reference: String,
    pub delta_micros: i64,
    pub created_at: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct WalletSnapshot {
    pub currency: String,
    pub balance_micros: i64,
    pub held_micros: u64,
    pub available_micros: i64,
    pub data: Vec<WalletEntry>,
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

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE wallet_accounts (
        caller TEXT NOT NULL, currency TEXT NOT NULL, balance_micros INTEGER NOT NULL,
        PRIMARY KEY(caller,currency)
    );
    CREATE TABLE wallet_entries (
        id INTEGER PRIMARY KEY, caller TEXT NOT NULL, currency TEXT NOT NULL,
        kind TEXT NOT NULL, reference TEXT NOT NULL, delta_micros INTEGER NOT NULL,
        created_at INTEGER NOT NULL, UNIQUE(kind,reference),
        FOREIGN KEY(caller,currency) REFERENCES wallet_accounts(caller,currency)
    );
    CREATE INDEX wallet_entries_account ON wallet_entries(caller,currency,id DESC);
    ALTER TABLE budget_reservations ADD COLUMN wallet_enabled INTEGER NOT NULL DEFAULT 0;
    CREATE INDEX budget_wallet_holds ON budget_reservations(caller,currency,wallet_enabled,state);",
    )
}

fn row(r: &Row<'_>) -> rusqlite::Result<WalletEntry> {
    let created: i64 = r.get(5)?;
    let created_at =
        u64::try_from(created).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(5, created))?;
    Ok(WalletEntry {
        caller: r.get(0)?,
        currency: r.get(1)?,
        kind: r.get(2)?,
        reference: r.get(3)?,
        delta_micros: r.get(4)?,
        created_at,
    })
}

pub(super) fn balance_and_held(
    tx: &Transaction<'_>,
    caller: &str,
    currency: &str,
) -> Result<(i64, u64), WalletError> {
    let balance: i64 = tx
        .query_row(
            "SELECT balance_micros FROM wallet_accounts WHERE caller=?1 AND currency=?2",
            params![caller, currency],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| WalletError::Unavailable)?
        .unwrap_or(0);
    let bad: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM budget_reservations WHERE caller=?1 AND currency=?2 AND (wallet_enabled NOT IN (0,1) OR (wallet_enabled=1 AND (held_micros<0 OR state NOT IN ('held','settled','released')))))", params![caller,currency], |r|r.get(0)).map_err(|_| WalletError::Unavailable)?;
    if bad {
        return Err(WalletError::Unavailable);
    }
    let held: i64 = tx.query_row("SELECT CAST(COALESCE(SUM(held_micros),0) AS BIGINT) FROM budget_reservations WHERE caller=?1 AND currency=?2 AND wallet_enabled=1 AND state='held'", params![caller,currency], |r|r.get(0)).map_err(|_| WalletError::Unavailable)?;
    Ok((
        balance,
        u64::try_from(held).map_err(|_| WalletError::Unavailable)?,
    ))
}

pub(super) struct Posting<'a> {
    pub caller: &'a str,
    pub currency: &'a str,
    pub kind: &'a str,
    pub reference: &'a str,
    pub delta_micros: i64,
    pub now: u64,
    pub protect_held: bool,
}

fn by_reference(
    tx: &Transaction<'_>,
    kind: &str,
    reference: &str,
) -> Result<Option<WalletEntry>, WalletError> {
    tx.query_row(
        "SELECT caller,currency,kind,reference,delta_micros,created_at FROM wallet_entries WHERE kind=?1 AND reference=?2",
        params![kind, reference], row,
    ).optional().map_err(|_| WalletError::Unavailable)
}

pub(super) fn append(
    tx: &Transaction<'_>,
    posting: Posting<'_>,
) -> Result<WalletEntry, WalletError> {
    let Posting {
        caller,
        currency,
        kind,
        reference,
        delta_micros,
        now,
        protect_held,
    } = posting;
    if !valid_text(caller)
        || !valid_currency(currency)
        || !valid_text(kind)
        || !valid_text(reference)
    {
        return Err(WalletError::Unavailable);
    }
    let timestamp = i64::try_from(now).map_err(|_| WalletError::Unavailable)?;
    if let Some(entry) = by_reference(tx, kind, reference)? {
        if entry.caller != caller
            || entry.currency != currency
            || entry.delta_micros != delta_micros
        {
            return Err(WalletError::Conflict);
        }
        return Ok(entry);
    }
    let (balance, held) = balance_and_held(tx, caller, currency)?;
    let next = balance
        .checked_add(delta_micros)
        .ok_or(WalletError::Unavailable)?;
    if protect_held && delta_micros < 0 && i128::from(next) < i128::from(held) {
        return Err(WalletError::Insufficient);
    }
    tx.execute(
        "INSERT INTO wallet_accounts(caller,currency,balance_micros) VALUES (?1,?2,?3)
        ON CONFLICT(caller,currency) DO UPDATE SET balance_micros=excluded.balance_micros",
        params![caller, currency, next],
    )
    .map_err(|_| WalletError::Unavailable)?;
    tx.execute("INSERT INTO wallet_entries(caller,currency,kind,reference,delta_micros,created_at) VALUES (?1,?2,?3,?4,?5,?6)",
        params![caller,currency,kind,reference,delta_micros,timestamp]).map_err(|_| WalletError::Unavailable)?;
    Ok(WalletEntry {
        caller: caller.into(),
        currency: currency.into(),
        kind: kind.into(),
        reference: reference.into(),
        delta_micros,
        created_at: now,
    })
}

impl Store {
    pub async fn wallet(
        &self,
        caller: &str,
        currency: &str,
    ) -> Result<WalletSnapshot, WalletError> {
        if !valid_text(caller) || !valid_currency(currency) || self.failed.load(Ordering::Acquire) {
            return Err(WalletError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_| WalletError::Unavailable)?;
            let tx=conn.transaction().map_err(|_| WalletError::Unavailable)?;
            let (balance,held)=balance_and_held(&tx,&caller,&currency)?;
            let held_i64=i64::try_from(held).map_err(|_| WalletError::Unavailable)?;
            let available=balance.checked_sub(held_i64).ok_or(WalletError::Unavailable)?;
            let mut stmt=tx.prepare("SELECT caller,currency,kind,reference,delta_micros,created_at FROM wallet_entries WHERE caller=?1 AND currency=?2 ORDER BY id DESC LIMIT 50").map_err(|_| WalletError::Unavailable)?;
            let entries=stmt.query_map(params![caller,currency],row).map_err(|_| WalletError::Unavailable)?.collect::<rusqlite::Result<Vec<_>>>().map_err(|_| WalletError::Unavailable)?;
            Ok(WalletSnapshot { currency,balance_micros:balance,held_micros:held,available_micros:available,data:entries })
        }).await.map_err(|_| WalletError::Unavailable)?
    }

    pub async fn adjust_wallet(
        &self,
        caller: &str,
        currency: &str,
        reference: &str,
        delta_micros: i64,
        now: u64,
    ) -> Result<WalletEntry, WalletError> {
        self.post_wallet_entry(Posting {
            caller,
            currency,
            kind: "adjustment",
            reference,
            delta_micros,
            now,
            protect_held: true,
        })
        .await
    }

    pub async fn daily_checkin(
        &self,
        caller: &str,
        currency: &str,
        amount_micros: i64,
        now: u64,
    ) -> Result<WalletEntry, WalletError> {
        if amount_micros <= 0 {
            return Err(WalletError::Unavailable);
        }
        let day = now / 86_400;
        let mut reference = format!("{day}:");
        for byte in Sha256::digest(caller.as_bytes()) {
            write!(&mut reference, "{byte:02x}").expect("format check-in reference");
        }
        self.post_wallet_entry(Posting {
            caller,
            currency,
            kind: "daily_checkin",
            reference: &reference,
            delta_micros: amount_micros,
            now,
            protect_held: true,
        })
        .await
    }

    async fn post_wallet_entry(&self, posting: Posting<'_>) -> Result<WalletEntry, WalletError> {
        let Posting {
            caller,
            currency,
            kind,
            reference,
            delta_micros,
            now,
            protect_held,
        } = posting;
        if !valid_text(caller)
            || !valid_currency(currency)
            || !valid_text(reference)
            || delta_micros == 0
            || self.failed.load(Ordering::Acquire)
        {
            return Err(WalletError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let reference = reference.to_owned();
        let kind = kind.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| WalletError::Unavailable)?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| WalletError::Unavailable)?;
            if kind == "daily_checkin"
                && let Some(entry) = by_reference(&tx, &kind, &reference)?
            {
                if entry.caller != caller || entry.currency != currency {
                    return Err(WalletError::Conflict);
                }
                return Ok(entry);
            }
            let entry = append(
                &tx,
                Posting {
                    caller: &caller,
                    currency: &currency,
                    kind: &kind,
                    reference: &reference,
                    delta_micros,
                    now,
                    protect_held,
                },
            )?;
            tx.commit().map_err(|_| WalletError::Unavailable)?;
            Ok(entry)
        })
        .await
        .map_err(|_| WalletError::Unavailable)?
    }
}
