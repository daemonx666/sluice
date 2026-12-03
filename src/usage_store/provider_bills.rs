use super::Store;
use super::database::{Queries, Row};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    sync::{Arc, atomic::Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBillLineInput {
    pub id: String,
    pub request_id: Option<String>,
    pub attempt_index: Option<usize>,
    pub actual_micros: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBillInput {
    pub upstream: String,
    pub reference: String,
    pub currency: String,
    pub lines: Vec<ProviderBillLineInput>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderBillError {
    Invalid,
    Conflict,
    NotFound,
    Unavailable,
}
#[derive(Clone, Debug, Serialize)]
pub struct ProviderBillSummary {
    pub id: String,
    pub upstream: String,
    pub reference: String,
    pub currency: String,
    pub imported_at: u64,
    pub line_count: usize,
}
#[derive(Serialize)]
pub struct ProviderBillImport {
    pub bill: ProviderBillSummary,
    pub created: bool,
}
#[derive(Serialize)]
pub struct ProviderBillLine {
    pub id: String,
    pub request_id: Option<String>,
    pub attempt_index: Option<usize>,
    pub actual_micros: i64,
    pub status: &'static str,
    pub estimated_micros: Option<u64>,
    pub difference_micros: Option<i64>,
}
#[derive(Serialize)]
pub struct ProviderBillDetail {
    pub bill: ProviderBillSummary,
    pub lines: Vec<ProviderBillLine>,
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE provider_bills (id TEXT PRIMARY KEY NOT NULL,upstream TEXT NOT NULL,reference TEXT NOT NULL,currency TEXT NOT NULL,imported_at INTEGER NOT NULL,line_count INTEGER NOT NULL,payload_hash BLOB NOT NULL,UNIQUE(upstream,reference), UNIQUE(id,upstream));
CREATE TABLE provider_bill_lines (bill_id TEXT NOT NULL,upstream TEXT NOT NULL,id TEXT NOT NULL,request_id TEXT,attempt_index INTEGER,actual_micros INTEGER NOT NULL,PRIMARY KEY(bill_id,id),FOREIGN KEY(bill_id,upstream) REFERENCES provider_bills(id,upstream));
CREATE UNIQUE INDEX provider_bill_attempt ON provider_bill_lines(upstream,request_id,attempt_index) WHERE request_id IS NOT NULL AND attempt_index IS NOT NULL;
CREATE INDEX provider_bills_upstream ON provider_bills(upstream,imported_at DESC,id DESC);")
}
fn sql(_: rusqlite::Error) -> ProviderBillError {
    ProviderBillError::Unavailable
}

fn line_insert_error(error: rusqlite::Error) -> ProviderBillError {
    if let rusqlite::Error::SqliteFailure(code, _) = error
        && matches!(
            code.extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE | rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
        )
    {
        return ProviderBillError::Conflict;
    }
    ProviderBillError::Unavailable
}
fn name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.trim() == s && !s.chars().any(char::is_control)
}
fn currency(s: &str) -> bool {
    s.len() == 3 && s.bytes().all(|v| v.is_ascii_uppercase())
}
type BillRow = (String, String, String, String, i64, i64);

fn summary(row: &Row<'_>) -> rusqlite::Result<BillRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}
fn decode(
    (id, upstream, reference, currency, imported_at, line_count): BillRow,
) -> Result<ProviderBillSummary, ProviderBillError> {
    if !name(&id)
        || !name(&upstream)
        || !name(&reference)
        || !self::currency(&currency)
        || imported_at < 0
        || !(1..=1000).contains(&line_count)
    {
        return Err(ProviderBillError::Unavailable);
    }
    Ok(ProviderBillSummary {
        id,
        upstream,
        reference,
        currency,
        imported_at: imported_at as u64,
        line_count: line_count as usize,
    })
}
impl Store {
    pub async fn import_provider_bill(
        &self,
        mut input: ProviderBillInput,
    ) -> Result<ProviderBillImport, ProviderBillError> {
        if !name(&input.upstream)
            || !name(&input.reference)
            || !currency(&input.currency)
            || input.lines.is_empty()
            || input.lines.len() > 1000
        {
            return Err(ProviderBillError::Invalid);
        }
        input.lines.sort_by(|a, b| a.id.cmp(&b.id));
        let mut ids = HashSet::new();
        let mut attempts = HashSet::new();
        for line in &input.lines {
            if !name(&line.id)
                || !ids.insert(&line.id)
                || line.request_id.is_some() != line.attempt_index.is_some()
                || line.request_id.as_ref().is_some_and(|r| !name(r))
                || line
                    .attempt_index
                    .is_some_and(|v| i64::try_from(v).is_err())
            {
                return Err(ProviderBillError::Invalid);
            }
            if let (Some(request), Some(index)) = (&line.request_id, line.attempt_index)
                && !attempts.insert((request, index))
            {
                return Err(ProviderBillError::Conflict);
            }
        }
        let data = serde_json::to_vec(&input).map_err(|_| ProviderBillError::Unavailable)?;
        let hash = Sha256::digest(data).to_vec();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| ProviderBillError::Unavailable)?
            .as_secs();
        let now = i64::try_from(now).map_err(|_| ProviderBillError::Unavailable)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(ProviderBillError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|ProviderBillError::Unavailable)?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            type Existing=(String,String,String,String,i64,i64,Vec<u8>);
            let existing:Option<Existing>=tx.query_row("SELECT id,upstream,reference,currency,imported_at,line_count,payload_hash FROM provider_bills WHERE upstream=?1 AND reference=?2",params![input.upstream,input.reference],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional().map_err(sql)?;
            if let Some((id,upstream,reference,currency,at,count,stored))=existing {if stored!=hash{return Err(ProviderBillError::Conflict);}return Ok(ProviderBillImport{bill:decode((id,upstream,reference,currency,at,count))?,created:false});}
            let id = uuid::Uuid::new_v4().to_string();
            let count = input.lines.len();
            tx.execute(
                "INSERT INTO provider_bills(id,upstream,reference,currency,imported_at,line_count,payload_hash)
                 VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![id,input.upstream,input.reference,input.currency,now,count as i64,hash],
            ).map_err(sql)?;
            {
                let mut insert = tx.prepare(
                    "INSERT INTO provider_bill_lines(bill_id,upstream,id,request_id,attempt_index,actual_micros)
                     VALUES(?1,?2,?3,?4,?5,?6)"
                ).map_err(sql)?;
                for line in &input.lines {
                    insert.execute(params![id,input.upstream,line.id,line.request_id,
                        line.attempt_index.map(|v|v as i64),line.actual_micros])
                        .map_err(line_insert_error)?;
                }
            }
            tx.commit().map_err(sql)?;Ok(ProviderBillImport{bill:ProviderBillSummary{id,upstream:input.upstream,reference:input.reference,currency:input.currency,imported_at:now as u64,line_count:count},created:true})
        }).await.map_err(|_|ProviderBillError::Unavailable)?
    }
    pub async fn provider_bills(
        &self,
        upstream: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ProviderBillSummary>, ProviderBillError> {
        if upstream.is_some_and(|s| !name(s)) || limit == 0 || limit > 1000 {
            return Err(ProviderBillError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ProviderBillError::Unavailable);
        }
        let upstream = upstream.map(str::to_owned);
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {let db=connection.lock().map_err(|_|ProviderBillError::Unavailable)?;let mut stmt=db.prepare("SELECT id,upstream,reference,currency,imported_at,line_count FROM provider_bills WHERE (CAST(?1 AS TEXT) IS NULL OR upstream=?1) ORDER BY imported_at DESC,id DESC LIMIT ?2").map_err(sql)?;let rows=stmt.query_map(params![upstream,limit as i64],summary).map_err(sql)?;let mut out=Vec::new();for row in rows {out.push(decode(row.map_err(sql)?)?);}Ok(out)}).await.map_err(|_|ProviderBillError::Unavailable)?
    }
    pub async fn provider_bill(&self, id: &str) -> Result<ProviderBillDetail, ProviderBillError> {
        if !name(id) {
            return Err(ProviderBillError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(ProviderBillError::Unavailable);
        }
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|ProviderBillError::Unavailable)?;let tx=db.transaction().map_err(sql)?;
            let raw=tx.query_row("SELECT id,upstream,reference,currency,imported_at,line_count FROM provider_bills WHERE id=?1",[&id],summary).optional().map_err(sql)?.ok_or(ProviderBillError::NotFound)?;let bill=decode(raw)?;
            let mut stmt = tx.prepare(
                "SELECT l.id,l.request_id,l.attempt_index,l.actual_micros,
                        a.upstream,a.dispatched,r.currency,a.cost_json
                 FROM provider_bill_lines l
                 LEFT JOIN usage_attempts a ON a.request_id=l.request_id AND a.attempt_index=l.attempt_index
                 LEFT JOIN usage_requests r ON r.request_id=a.request_id
                 WHERE l.bill_id=?1 ORDER BY l.id LIMIT 1001"
            ).map_err(sql)?;
            let rows = stmt.query_map([&id], |row| {
                Ok((
                    row.get::<_,String>(0)?, row.get::<_,Option<String>>(1)?,
                    row.get::<_,Option<i64>>(2)?, row.get::<_,i64>(3)?,
                    row.get::<_,Option<String>>(4)?, row.get::<_,Option<i64>>(5)?,
                    row.get::<_,Option<String>>(6)?, row.get::<_,Option<String>>(7)?,
                ))
            }).map_err(sql)?;
            let mut lines = Vec::new();
            for row in rows {
                let (id,request,index,actual,upstream,dispatched,currency,cost) = row.map_err(sql)?;
                if !name(&id) || request.is_some() != index.is_some()
                    || request.as_ref().is_some_and(|s| !name(s))
                    || index.is_some_and(|i| usize::try_from(i).is_err())
                {
                    return Err(ProviderBillError::Unavailable);
                }
                let mut status = match (upstream.as_deref(), dispatched, currency.as_deref()) {
                    (_, None | Some(0), _) => "unmatched",
                    (Some(upstream), Some(1), _) if upstream != bill.upstream => "upstream_mismatch",
                    (Some(_), Some(1), Some(currency)) if currency != bill.currency => "currency_mismatch",
                    (Some(_), Some(1), _) => "unknown_estimate",
                    _ => return Err(ProviderBillError::Unavailable),
                };
                let mut estimated = None;
                let mut difference = None;
                if status == "unknown_estimate" && currency.is_some() && let Some(cost) = cost {
                    if cost.len() > super::MAX_QUOTE_BYTES {
                        return Err(ProviderBillError::Unavailable);
                    }
                    let quote: crate::pricing::Quote = serde_json::from_str(&cost).map_err(|_| ProviderBillError::Unavailable)?;
                    if let Some(value) = quote.amount_micros {
                        estimated = Some(value);
                        let delta = i128::from(actual) - i128::from(value);
                        status = if delta == 0 { "matched" } else { "difference" };
                        difference = i64::try_from(delta).ok();
                    }
                }
                lines.push(ProviderBillLine {
                    id, request_id: request, attempt_index: index.map(|v| v as usize),
                    actual_micros: actual, status, estimated_micros: estimated, difference_micros: difference,
                });
            }
            if lines.len() != bill.line_count {
                return Err(ProviderBillError::Unavailable);
            }
            Ok(ProviderBillDetail { bill, lines })
        }).await.map_err(|_|ProviderBillError::Unavailable)?
    }
}
