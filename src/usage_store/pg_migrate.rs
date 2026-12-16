use super::{Store, UsageConfig, pg_driver};
use postgres::{
    Client,
    types::{ToSql, Type},
};
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
    types::ValueRef,
};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    fs::{self, File},
    io::Read,
    path::Path,
    thread,
    time::{Duration, Instant},
};

// Parents precede children; the registry identity belongs to the destination backend.
const TABLES: &[&str] = &[
    "usage_requests",
    "usage_attempts",
    "wallet_accounts",
    "wallet_entries",
    "wallet_orders",
    "wallet_checkout_events",
    "wallet_refunds",
    "wallet_subscriptions",
    "budget_reservations",
    "budget_reconciliations",
    "wallet_vouchers",
    "voucher_redemptions",
    "wallet_referral_codes",
    "wallet_referral_bindings",
    "wallet_referral_rewards",
    "user_preferences",
    "user_announcement_reads",
    "extensions",
    "extension_versions",
    "identity_teams",
    "identity_members",
    "identity_keys",
    "identity_invitations",
    "identity_login_bindings",
    "identity_login_sessions",
    "identity_oidc_reauth",
    "identity_local_credentials",
    "identity_local_session_state",
    "identity_local_totp",
    "identity_local_passkeys",
    "identity_local_challenges",
    "identity_local_recovery_codes",
    "identity_local_recovery_tokens",
    "identity_issued_keys",
    "provider_bills",
    "provider_bill_lines",
    "business_mcp_calls",
    "relay_state",
    "site_settings",
    "relay_groups",
    "relay_users",
];

/// Rows every initialized destination already holds (the relay revision row
/// and the default group). They are not user data: an otherwise empty
/// destination is still empty, and the source's own rows replace them.
fn seed_only(table: &str) -> Option<&'static str> {
    match table {
        "relay_state" => Some(
            "SELECT NOT EXISTS(SELECT 1 FROM relay_state WHERE singleton<>1 OR settings_revision<>0 OR directory_revision<>0 OR setup_completed_at IS NOT NULL)",
        ),
        "relay_groups" => {
            Some("SELECT NOT EXISTS(SELECT 1 FROM relay_groups WHERE id<>'default' OR revision<>0)")
        }
        _ => None,
    }
}
const GATE: i64 = 7214901123142871;
const ERROR: &str = "usage migration failed";
fn file_digest(path: &Path) -> Result<String, String> {
    let mut file = File::open(path).map_err(|_| ERROR.to_owned())?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 65536];
    loop {
        let n = file.read(&mut buffer).map_err(|_| ERROR.to_owned())?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    let mut output = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut output, "{byte:02x}").map_err(|_| ERROR.to_owned())?;
    }
    Ok(output)
}
fn snapshot_copy(path: &Path) -> Result<(Connection, String), String> {
    let metadata = fs::symlink_metadata(path).map_err(|_| ERROR.to_owned())?;
    if !metadata.file_type().is_file() {
        return Err("migration source must be a regular file".into());
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        match fs::symlink_metadata(sidecar) {
            Ok(_) => return Err("migration source has SQLite sidecars".into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(ERROR.into()),
        }
    }
    let digest = file_digest(path)?;
    let source = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| ERROR.to_owned())?;
    source
        .busy_timeout(Duration::from_secs(3))
        .map_err(|_| ERROR.to_owned())?;
    let result: String = source
        .query_row("PRAGMA quick_check", [], |r| r.get(0))
        .map_err(|_| ERROR.to_owned())?;
    if result != "ok" {
        return Err("migration source integrity check failed".into());
    }
    let mut copy = Connection::open_in_memory().map_err(|_| ERROR.to_owned())?;
    {
        let backup = Backup::new(&source, &mut copy).map_err(|_| ERROR.to_owned())?;
        let limit = Instant::now() + Duration::from_secs(30);
        loop {
            if Instant::now() >= limit {
                return Err("migration source snapshot timed out".into());
            }
            match backup.step(256).map_err(|_| ERROR.to_owned())? {
                StepResult::Done => break,
                StepResult::More => {}
                StepResult::Busy | StepResult::Locked => thread::sleep(Duration::from_millis(10)),
                _ => return Err(ERROR.into()),
            }
        }
    }
    if file_digest(path)? != digest {
        return Err("migration source changed during snapshot".into());
    }
    Ok((copy, digest))
}
fn source_snapshot(path: &Path) -> Result<(Connection, String), String> {
    let (mut copy, digest) = snapshot_copy(path)?;
    let version: i64 = copy
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|_| ERROR.to_owned())?;
    if !(1..=22).contains(&version) {
        return Err("unsupported migration source version".into());
    }
    copy.prepare("SELECT request_id FROM usage_requests LIMIT 0")
        .and_then(|_| copy.prepare("SELECT request_id FROM usage_attempts LIMIT 0"))
        .map_err(|_| "not a usage database".to_owned())?;
    Store::migrate_sqlite(&mut copy)?;
    let mut stmt = copy
        .prepare("PRAGMA foreign_key_check")
        .map_err(|_| ERROR.to_owned())?;
    if stmt
        .query([])
        .map_err(|_| ERROR.to_owned())?
        .next()
        .map_err(|_| ERROR.to_owned())?
        .is_some()
    {
        return Err("migration source foreign key check failed".into());
    }
    drop(stmt);
    Ok((copy, digest))
}
fn columns(db: &Connection, table: &str) -> Result<Vec<String>, String> {
    let mut stmt = db
        .prepare(&format!("PRAGMA table_info(\"{table}\")"))
        .map_err(|_| ERROR.to_owned())?;
    let rows = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .map_err(|_| ERROR.to_owned())?;
    let mut result = Vec::new();
    for row in rows {
        let name = row.map_err(|_| ERROR.to_owned())?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err(ERROR.into());
        }
        result.push(name);
    }
    if result.is_empty() {
        return Err(ERROR.into());
    }
    Ok(result)
}
enum Param {
    Text(Option<String>),
    Integer(Option<i64>),
    Bytes(Option<Vec<u8>>),
}
impl Param {
    fn sql(&self) -> &(dyn ToSql + Sync) {
        match self {
            Self::Text(v) => v,
            Self::Integer(v) => v,
            Self::Bytes(v) => v,
        }
    }
}
fn value(value: ValueRef<'_>, kind: &Type) -> Result<Param, String> {
    if *kind == Type::TEXT {
        return match value {
            ValueRef::Null => Ok(Param::Text(None)),
            ValueRef::Text(v) => Ok(Param::Text(Some(
                std::str::from_utf8(v)
                    .map_err(|_| ERROR.to_owned())?
                    .to_owned(),
            ))),
            _ => Err("migration source has invalid column type".into()),
        };
    }
    if *kind == Type::INT8 {
        return match value {
            ValueRef::Null => Ok(Param::Integer(None)),
            ValueRef::Integer(v) => Ok(Param::Integer(Some(v))),
            _ => Err("migration source has invalid column type".into()),
        };
    }
    if *kind == Type::BYTEA {
        return match value {
            ValueRef::Null => Ok(Param::Bytes(None)),
            ValueRef::Blob(v) => Ok(Param::Bytes(Some(v.to_vec()))),
            _ => Err("migration source has invalid column type".into()),
        };
    }
    Err("migration source has invalid column type".into())
}

fn import_rows(tx: &mut postgres::Transaction<'_>, source: &Connection) -> Result<usize, String> {
    let mut count = 0usize;
    for &table in TABLES {
        if seed_only(table).is_some() {
            tx.batch_execute(&format!("DELETE FROM \"{table}\""))
                .map_err(|_| ERROR.to_owned())?;
        }
        let imported = import_table(tx, source, table, table)?;
        count = count.checked_add(imported).ok_or(ERROR)?;
    }
    let largest: i64 = tx
        .query_one("SELECT COALESCE(MAX(id),0) FROM wallet_entries", &[])
        .map_err(|_| ERROR.to_owned())?
        .try_get(0)
        .map_err(|_| ERROR.to_owned())?;
    let next_id = largest.max(0).checked_add(1).ok_or(ERROR)?;
    tx.batch_execute(&format!(
        "ALTER TABLE wallet_entries ALTER COLUMN id RESTART WITH {next_id}"
    ))
    .map_err(|_| ERROR.to_owned())?;
    let inconsistent: bool = tx.query_one(
        "SELECT EXISTS (
            SELECT 1 FROM wallet_accounts a
            LEFT JOIN (SELECT caller,currency,SUM(delta_micros) AS posted FROM wallet_entries GROUP BY caller,currency) e
              ON e.caller=a.caller AND e.currency=a.currency
            WHERE a.balance_micros <> COALESCE(e.posted,0)
        )", &[],
    ).map_err(|_|ERROR.to_owned())?.try_get(0).map_err(|_|ERROR.to_owned())?;
    if inconsistent {
        return Err("historical wallet balances do not match the ledger".into());
    }
    Ok(count)
}
pub(super) fn import(config: &UsageConfig, source: &Path) -> Result<usize, String> {
    let (snapshot, digest) = source_snapshot(source)?;
    let mut client: Client = pg_driver::open_postgres(config)?;
    pg_driver::initialize_postgres(&mut client)?;
    let mut tx = client.transaction().map_err(|_| ERROR.to_owned())?;
    let acquired: bool = tx
        .query_one(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(current_schema()::text,$1))",
            &[&GATE],
        )
        .map_err(|_| ERROR.to_owned())?
        .get(0);
    if !acquired {
        return Err("usage database is in use".into());
    }
    let previous = tx
        .query_opt(
            "SELECT digest,row_count FROM sluice_migration_history WHERE singleton=1",
            &[],
        )
        .map_err(|_| ERROR.to_owned())?;
    let history_count: i64 = tx
        .query_one("SELECT COUNT(*) FROM sluice_migration_history", &[])
        .map_err(|_| ERROR.to_owned())?
        .get(0);
    if let Some(row) = previous {
        let stored: String = row.get(0);
        let count: i64 = row.get(1);
        if history_count != 1 || stored != digest || count < 0 {
            return Err("usage database already imported".into());
        }
        return usize::try_from(count).map_err(|_| ERROR.to_owned());
    }
    if history_count != 0 {
        return Err("invalid migration history".into());
    }
    for &table in TABLES {
        let empty: bool = match seed_only(table) {
            Some(sql) => tx.query_one(sql, &[]),
            None => tx.query_one(
                &format!("SELECT NOT EXISTS(SELECT 1 FROM \"{table}\")"),
                &[],
            ),
        }
        .map_err(|_| ERROR.to_owned())?
        .get(0);
        if !empty {
            return Err("usage destination is not empty".into());
        }
    }
    let dispatch: bool = tx
        .query_one("SELECT EXISTS(SELECT 1 FROM sluice_dispatch)", &[])
        .map_err(|_| ERROR.to_owned())?
        .get(0);
    if dispatch {
        return Err("usage destination is not empty".into());
    }
    let count = import_rows(&mut tx, &snapshot)?;
    let count_db = i64::try_from(count).map_err(|_| ERROR.to_owned())?;
    tx.execute(
        "INSERT INTO sluice_migration_history(singleton,digest,row_count) VALUES(1,$1,$2)",
        &[&digest, &count_db],
    )
    .map_err(|_| ERROR.to_owned())?;
    tx.commit().map_err(|_| ERROR.to_owned())?;
    Ok(count)
}

pub(super) fn import_resource(
    config: &UsageConfig,
    kind: &str,
    source: &Path,
) -> Result<usize, String> {
    use crate::{
        media_jobs_store::JobStore,
        response_store::{ResourceKind, ResponseStore},
    };
    let (source_table, target, ddl) = match kind {
        "responses" => {
            let (table, ddl) = ResponseStore::postgres_schema(ResourceKind::Responses);
            ("responses", table, ddl)
        }
        "gemini-cache" => {
            let (table, ddl) = ResponseStore::postgres_schema(ResourceKind::Gemini);
            ("responses", table, ddl)
        }
        "media-jobs" => {
            let (table, ddl) = JobStore::postgres_schema();
            ("media_jobs", table, ddl)
        }
        _ => return Err("invalid resource migration kind".into()),
    };
    let (mut snapshot, digest) = snapshot_copy(source)?;
    let version: i64 = snapshot
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|_| ERROR.to_owned())?;
    if !(1..=2).contains(&version) {
        return Err("unsupported resource source version".into());
    }
    match kind {
        "responses" | "gemini-cache" => ResponseStore::migrate_sqlite(&mut snapshot)?,
        "media-jobs" => JobStore::migrate_sqlite(&mut snapshot)?,
        _ => unreachable!(),
    }
    validate_resource(&snapshot, kind)?;
    let mut client = pg_driver::open_postgres(config)?;
    pg_driver::initialize_postgres(&mut client)?;
    let mut tx = client.transaction().map_err(|_| ERROR.to_owned())?;
    let acquired: bool = tx
        .query_one(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(current_schema()::text,$1))",
            &[&GATE],
        )
        .map_err(|_| ERROR.to_owned())?
        .get(0);
    if !acquired {
        return Err("usage database is in use".into());
    }
    tx.batch_execute(ddl).map_err(|_| ERROR.to_owned())?;
    pg_driver::verify_resource_schema(&mut tx, ddl)?;
    const HISTORY: &str = "CREATE TABLE IF NOT EXISTS sluice_resource_migration_history (kind TEXT PRIMARY KEY NOT NULL,digest TEXT NOT NULL,row_count BIGINT NOT NULL)";
    tx.batch_execute(HISTORY).map_err(|_| ERROR.to_owned())?;
    pg_driver::verify_resource_schema(&mut tx, HISTORY)?;
    let previous = tx
        .query_opt(
            "SELECT digest,row_count FROM sluice_resource_migration_history WHERE kind=$1",
            &[&kind],
        )
        .map_err(|_| ERROR.to_owned())?;
    if let Some(row) = previous {
        let existing: String = row.try_get(0).map_err(|_| ERROR.to_owned())?;
        let count: i64 = row.try_get(1).map_err(|_| ERROR.to_owned())?;
        if existing != digest || count < 0 {
            return Err("resource database already imported".into());
        }
        return usize::try_from(count).map_err(|_| ERROR.to_owned());
    }
    let present: bool = tx
        .query_one(&format!("SELECT EXISTS(SELECT 1 FROM \"{target}\")"), &[])
        .map_err(|_| ERROR.to_owned())?
        .try_get(0)
        .map_err(|_| ERROR.to_owned())?;
    if present {
        return Err("resource destination is not empty".into());
    }
    let count = import_table(&mut tx, &snapshot, source_table, target)?;
    let count_db = i64::try_from(count).map_err(|_| ERROR.to_owned())?;
    tx.execute(
        "INSERT INTO sluice_resource_migration_history(kind,digest,row_count) VALUES($1,$2,$3)",
        &[&kind, &digest, &count_db],
    )
    .map_err(|_| ERROR.to_owned())?;
    tx.commit().map_err(|_| ERROR.to_owned())?;
    Ok(count)
}

fn validate_resource(db: &Connection, kind: &str) -> Result<(), String> {
    let sql = if kind == "media-jobs" {
        "SELECT public_id,upstream_id,caller,alias,upstream,account,model,base_url,expires_at,state,digest,idempotency_key,provider FROM media_jobs"
    } else {
        "SELECT public_id,upstream_id,caller,alias,upstream,account,model,base_url,expires_at,metadata_json FROM responses"
    };
    let mut stmt = db
        .prepare(sql)
        .map_err(|_| "invalid resource source".to_owned())?;
    let mut rows = stmt.query([]).map_err(|_| ERROR.to_owned())?;
    while let Some(row) = rows.next().map_err(|_| ERROR.to_owned())? {
        let public_id: String = row.get(0).map_err(|_| ERROR.to_owned())?;
        let valid_id = match kind {
            "responses" => crate::response_context::valid_public_id(&public_id),
            "gemini-cache" => crate::gemini_cache::valid_public_name(&public_id),
            "media-jobs" => crate::media_jobs::valid_public_id(&public_id),
            _ => false,
        };
        if !valid_id {
            return Err("resource source has invalid public ID".into());
        }
        let upstream_id: String = row.get(1).map_err(|_| ERROR.to_owned())?;
        for i in 2..=7 {
            let field: String = row.get(i).map_err(|_| ERROR.to_owned())?;
            if field.is_empty() {
                return Err("resource source has invalid binding".into());
            }
        }
        let expiry: i64 = row.get(8).map_err(|_| ERROR.to_owned())?;
        if expiry <= 0 {
            return Err("resource source has invalid expiry".into());
        }
        if kind == "media-jobs" {
            let state: String = row.get(9).map_err(|_| ERROR.to_owned())?;
            let digest: String = row.get(10).map_err(|_| ERROR.to_owned())?;
            let key: Option<String> = row.get(11).map_err(|_| ERROR.to_owned())?;
            let provider: String = row.get(12).map_err(|_| ERROR.to_owned())?;
            if !matches!(state.as_str(), "pending" | "assigned" | "rejected")
                || (state == "assigned") != !upstream_id.is_empty()
                || digest.is_empty()
                || key.as_ref().is_some_and(String::is_empty)
                || crate::media_jobs::VideoProvider::from_storage(&provider).is_none()
            {
                return Err("resource source has invalid job".into());
            }
        } else {
            if upstream_id.is_empty() {
                return Err("resource source has invalid binding".into());
            }
            let metadata: Option<String> = row.get(9).map_err(|_| ERROR.to_owned())?;
            if let Some(raw) = metadata
                && (raw.len() > 65_536
                    || !serde_json::from_str::<serde_json::Value>(&raw)
                        .is_ok_and(|v| v.is_object()))
            {
                return Err("resource source has invalid metadata".into());
            }
        }
    }
    Ok(())
}

fn import_table(
    tx: &mut postgres::Transaction<'_>,
    source: &Connection,
    source_table: &str,
    target: &str,
) -> Result<usize, String> {
    let names = columns(source, source_table)?;
    let pg_names:Vec<String>=tx.query("SELECT column_name::text FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1 ORDER BY ordinal_position",&[&target]).map_err(|_|ERROR.to_owned())?.iter().map(|r|r.get(0)).collect();
    let mut src_sorted = names.clone();
    src_sorted.sort_unstable();
    let mut dst_sorted = pg_names;
    dst_sorted.sort_unstable();
    if src_sorted != dst_sorted {
        return Err("migration schema mismatch".into());
    }
    let cols = names
        .iter()
        .map(|n| format!("\"{n}\""))
        .collect::<Vec<_>>()
        .join(",");
    let placeholders = (1..=names.len())
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(",");
    let prepared = tx
        .prepare(&format!(
            "INSERT INTO \"{target}\" ({cols}) VALUES ({placeholders})"
        ))
        .map_err(|_| ERROR.to_owned())?;
    let mut stmt = source
        .prepare(&format!("SELECT {cols} FROM \"{source_table}\""))
        .map_err(|_| ERROR.to_owned())?;
    let mut rows = stmt.query([]).map_err(|_| ERROR.to_owned())?;
    let mut count = 0usize;
    while let Some(row) = rows.next().map_err(|_| ERROR.to_owned())? {
        let mut values = Vec::with_capacity(names.len());
        for (i, kind) in prepared.params().iter().enumerate() {
            values.push(value(row.get_ref(i).map_err(|_| ERROR.to_owned())?, kind)?);
        }
        let bindings: Vec<&(dyn ToSql + Sync)> = values.iter().map(Param::sql).collect();
        tx.execute(&prepared, &bindings)
            .map_err(|_| ERROR.to_owned())?;
        count = count.checked_add(1).ok_or(ERROR)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    #[test]
    fn import_inventory_covers_identity_tables_with_parents_first() {
        let mut sqlite = rusqlite::Connection::open_in_memory().unwrap();
        super::Store::migrate_sqlite(&mut sqlite).unwrap();
        let identity: Vec<String> = sqlite
            .prepare("SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE 'identity_%' OR name LIKE 'relay_%' OR name='site_settings')")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            identity
                .iter()
                .any(|name| name == "identity_local_passkeys")
        );
        // The call records have no parents, so only their presence matters.
        assert!(super::TABLES.contains(&"business_mcp_calls"));
        let mut parents = sqlite
            .prepare(r#"SELECT DISTINCT "table" FROM pragma_foreign_key_list(?1)"#)
            .unwrap();
        for table in &identity {
            let position = super::TABLES
                .iter()
                .position(|name| name == table)
                .unwrap_or_else(|| panic!("{table} is not exported"));
            let owners: Vec<String> = parents
                .query_map([table], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            for owner in owners.iter().filter(|owner| *owner != table) {
                let parent = super::TABLES
                    .iter()
                    .position(|name| name == owner)
                    .unwrap_or_else(|| panic!("{owner} is not exported"));
                assert!(parent < position, "{owner} must precede {table}");
            }
        }
    }
}
