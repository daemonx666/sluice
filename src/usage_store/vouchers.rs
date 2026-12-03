use super::database::{Queries, Row};
use super::{
    Store,
    wallet::{self, Posting, WalletError},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    sync::{Arc, atomic::Ordering},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VoucherSpec {
    pub reference: String,
    pub code: String,
    pub amount_micros: u64,
    pub max_redemptions: u64,
    pub expires_at: u64,
}
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Voucher {
    pub id: String,
    pub reference: String,
    pub currency: String,
    pub amount_micros: u64,
    pub max_redemptions: u64,
    pub redeemed_count: u64,
    pub expires_at: u64,
    pub revoked_at: Option<u64>,
}
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Redemption {
    pub id: String,
    pub voucher_id: String,
    pub amount_micros: u64,
    pub currency: String,
    pub redeemed_at: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VoucherError {
    Invalid,
    Conflict,
    NotFound,
    Unavailable,
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE wallet_vouchers (
        id TEXT PRIMARY KEY NOT NULL, reference TEXT NOT NULL UNIQUE, code_hash TEXT NOT NULL UNIQUE,
        currency TEXT NOT NULL, amount_micros INTEGER NOT NULL, max_redemptions INTEGER NOT NULL,
        redeemed_count INTEGER NOT NULL, expires_at INTEGER NOT NULL, revoked_at INTEGER, created_at INTEGER NOT NULL
    );
    CREATE TABLE voucher_redemptions (
        id TEXT PRIMARY KEY NOT NULL, voucher_id TEXT NOT NULL REFERENCES wallet_vouchers(id),
        caller TEXT NOT NULL, amount_micros INTEGER NOT NULL, currency TEXT NOT NULL,
        redeemed_at INTEGER NOT NULL, UNIQUE(voucher_id,caller)
    );
    CREATE INDEX voucher_redemptions_voucher ON voucher_redemptions(voucher_id);")
}
fn valid_text(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn valid_code(value: &str) -> bool {
    (32..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
fn valid_currency(value: &str) -> bool {
    value.len() == 3 && value.bytes().all(|b| b.is_ascii_uppercase())
}
fn code_hash(code: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"sluice-wallet-voucher-v1");
    hash.update((code.len() as u64).to_be_bytes());
    hash.update(code.as_bytes());
    let mut output = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut output, "{byte:02x}").expect("format hash");
    }
    output
}
fn db_error(error: rusqlite::Error) -> VoucherError {
    match error {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            VoucherError::Conflict
        }
        _ => VoucherError::Unavailable,
    }
}
fn wallet_error(error: WalletError) -> VoucherError {
    match error {
        WalletError::Conflict => VoucherError::Conflict,
        _ => VoucherError::Unavailable,
    }
}
struct StoredVoucher {
    voucher: Voucher,
    hash: String,
}
const SELECT: &str = "SELECT id,reference,currency,amount_micros,max_redemptions,redeemed_count,expires_at,revoked_at,code_hash FROM wallet_vouchers";
fn voucher_row(row: &Row<'_>) -> rusqlite::Result<StoredVoucher> {
    let id: String = row.get(0)?;
    let reference: String = row.get(1)?;
    let currency: String = row.get(2)?;
    let amount: i64 = row.get(3)?;
    let maximum: i64 = row.get(4)?;
    let count: i64 = row.get(5)?;
    let expires: i64 = row.get(6)?;
    let revoked: Option<i64> = row.get(7)?;
    let hash: String = row.get(8)?;
    if !valid_text(&id)
        || !valid_text(&reference)
        || !valid_currency(&currency)
        || amount <= 0
        || maximum <= 0
        || count < 0
        || count > maximum
        || expires < 0
        || revoked.is_some_and(|v| v < 0)
        || hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(StoredVoucher {
        voucher: Voucher {
            id,
            reference,
            currency,
            amount_micros: amount as u64,
            max_redemptions: maximum as u64,
            redeemed_count: count as u64,
            expires_at: expires as u64,
            revoked_at: revoked.map(|v| v as u64),
        },
        hash,
    })
}
fn redemption_row(row: &Row<'_>) -> rusqlite::Result<Redemption> {
    let id: String = row.get(0)?;
    let voucher_id: String = row.get(1)?;
    let amount: i64 = row.get(2)?;
    let currency: String = row.get(3)?;
    let time: i64 = row.get(4)?;
    if !valid_text(&id)
        || !valid_text(&voucher_id)
        || amount <= 0
        || !valid_currency(&currency)
        || time < 0
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(Redemption {
        id,
        voucher_id,
        amount_micros: amount as u64,
        currency,
        redeemed_at: time as u64,
    })
}

impl Store {
    pub async fn create_voucher(
        &self,
        currency: &str,
        spec: &VoucherSpec,
        now: u64,
    ) -> Result<Voucher, VoucherError> {
        if !valid_currency(currency)
            || !valid_text(&spec.reference)
            || !valid_code(&spec.code)
            || spec.amount_micros == 0
            || spec.max_redemptions == 0
        {
            return Err(VoucherError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(VoucherError::Unavailable);
        }
        let amount = i64::try_from(spec.amount_micros).map_err(|_| VoucherError::Invalid)?;
        let maximum = i64::try_from(spec.max_redemptions).map_err(|_| VoucherError::Invalid)?;
        let expiry = i64::try_from(spec.expires_at).map_err(|_| VoucherError::Invalid)?;
        let time = i64::try_from(now).map_err(|_| VoucherError::Invalid)?;
        let reference = spec.reference.clone();
        let hash = code_hash(&spec.code);
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|VoucherError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|VoucherError::Unavailable)?;
            let existing=tx.query_row(&format!("{SELECT} WHERE reference=?1"),[&reference],voucher_row).optional().map_err(|_|VoucherError::Unavailable)?;
            if let Some(existing)=existing {
                let v=&existing.voucher;
                if existing.hash != hash || v.currency != currency || v.amount_micros != amount as u64
                    || v.max_redemptions != maximum as u64 || v.expires_at != expiry as u64 { return Err(VoucherError::Conflict); }
                return Ok(existing.voucher);
            }
            if expiry<=time { return Err(VoucherError::Invalid); }
            let id=uuid::Uuid::new_v4().to_string();
            tx.execute("INSERT INTO wallet_vouchers(id,reference,code_hash,currency,amount_micros,max_redemptions,redeemed_count,expires_at,revoked_at,created_at) VALUES (?1,?2,?3,?4,?5,?6,0,?7,NULL,?8)",params![id,reference,hash,currency,amount,maximum,expiry,time]).map_err(db_error)?;
            let voucher=tx.query_row(&format!("{SELECT} WHERE id=?1"),[&id],voucher_row).map_err(|_|VoucherError::Unavailable)?.voucher;
            tx.commit().map_err(|_|VoucherError::Unavailable)?;
            Ok(voucher)
        }).await.map_err(|_|VoucherError::Unavailable)?
    }

    pub async fn voucher(&self, id: &str) -> Result<Voucher, VoucherError> {
        if !valid_text(id) {
            return Err(VoucherError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(VoucherError::Unavailable);
        }
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| VoucherError::Unavailable)?;
            Ok(conn
                .query_row(&format!("{SELECT} WHERE id=?1"), [&id], voucher_row)
                .optional()
                .map_err(|_| VoucherError::Unavailable)?
                .ok_or(VoucherError::NotFound)?
                .voucher)
        })
        .await
        .map_err(|_| VoucherError::Unavailable)?
    }

    pub async fn revoke_voucher(&self, id: &str, now: u64) -> Result<Voucher, VoucherError> {
        if !valid_text(id) {
            return Err(VoucherError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(VoucherError::Unavailable);
        }
        let time = i64::try_from(now).map_err(|_| VoucherError::Invalid)?;
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| VoucherError::Unavailable)?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| VoucherError::Unavailable)?;
            let prior = tx
                .query_row(&format!("{SELECT} WHERE id=?1"), [&id], voucher_row)
                .optional()
                .map_err(|_| VoucherError::Unavailable)?
                .ok_or(VoucherError::NotFound)?;
            if prior.voucher.revoked_at.is_some() {
                return Ok(prior.voucher);
            }
            tx.execute(
                "UPDATE wallet_vouchers SET revoked_at=?2 WHERE id=?1 AND revoked_at IS NULL",
                params![id, time],
            )
            .map_err(|_| VoucherError::Unavailable)?;
            let voucher = tx
                .query_row(&format!("{SELECT} WHERE id=?1"), [&id], voucher_row)
                .map_err(|_| VoucherError::Unavailable)?
                .voucher;
            tx.commit().map_err(|_| VoucherError::Unavailable)?;
            Ok(voucher)
        })
        .await
        .map_err(|_| VoucherError::Unavailable)?
    }

    pub async fn redeem_voucher(
        &self,
        caller: &str,
        currency: &str,
        code: &str,
        now: u64,
    ) -> Result<Redemption, VoucherError> {
        if !valid_text(caller) || !valid_currency(currency) {
            return Err(VoucherError::Invalid);
        }
        if !valid_code(code) {
            return Err(VoucherError::NotFound);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(VoucherError::Unavailable);
        }
        let time = i64::try_from(now).map_err(|_| VoucherError::Invalid)?;
        let hash = code_hash(code);
        let caller = caller.to_owned();
        let currency = currency.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|VoucherError::Unavailable)?;
            let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|_|VoucherError::Unavailable)?;
            let voucher=tx.query_row(&format!("{SELECT} WHERE code_hash=?1 AND currency=?2"),params![hash,currency],voucher_row).optional().map_err(|_|VoucherError::Unavailable)?.ok_or(VoucherError::NotFound)?.voucher;
            let previous=tx.query_row("SELECT id,voucher_id,amount_micros,currency,redeemed_at FROM voucher_redemptions WHERE voucher_id=?1 AND caller=?2",params![voucher.id,caller],redemption_row).optional().map_err(|_|VoucherError::Unavailable)?;
            if let Some(previous)=previous {
                if previous.amount_micros != voucher.amount_micros || previous.currency != voucher.currency { return Err(VoucherError::Unavailable); }
                return Ok(previous);
            }
            if voucher.revoked_at.is_some() || voucher.expires_at <= now || voucher.redeemed_count >= voucher.max_redemptions { return Err(VoucherError::NotFound); }
            let id=uuid::Uuid::new_v4().to_string();
            let amount=i64::try_from(voucher.amount_micros).map_err(|_|VoucherError::Unavailable)?;
            wallet::append(&tx,Posting {caller:&caller,currency:&currency,kind:"voucher",reference:&id,delta_micros:amount,now,protect_held:false}).map_err(wallet_error)?;
            tx.execute("INSERT INTO voucher_redemptions(id,voucher_id,caller,amount_micros,currency,redeemed_at) VALUES (?1,?2,?3,?4,?5,?6)",params![id,voucher.id,caller,amount,currency,time]).map_err(db_error)?;
            let updated=tx.execute("UPDATE wallet_vouchers SET redeemed_count=redeemed_count+1 WHERE id=?1 AND revoked_at IS NULL AND expires_at>?2 AND redeemed_count<max_redemptions",params![voucher.id,time]).map_err(|_|VoucherError::Unavailable)?;
            if updated!=1 { return Err(VoucherError::NotFound); }
            let receipt=tx.query_row("SELECT id,voucher_id,amount_micros,currency,redeemed_at FROM voucher_redemptions WHERE id=?1",[&id],redemption_row).map_err(|_|VoucherError::Unavailable)?;
            tx.commit().map_err(|_|VoucherError::Unavailable)?;
            Ok(receipt)
        }).await.map_err(|_|VoucherError::Unavailable)?
    }
}
