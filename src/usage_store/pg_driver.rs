use super::{Store, UsageConfig};
use postgres::{
    Client,
    config::{Host, SslMode, TargetSessionAttrs},
    types::{ToSql, Type},
};
use rusqlite::{Connection, Error, types::Value};
use std::{env, net::IpAddr, time::Duration};

pub(super) fn open_postgres(config: &UsageConfig) -> Result<Client, String> {
    let name = config
        .postgres_url_env
        .as_ref()
        .ok_or("PostgreSQL URL unavailable")?;
    let raw = env::var(name).map_err(|_| "PostgreSQL URL unavailable")?;
    let mut options: postgres::Config = raw.parse().map_err(|_| "invalid PostgreSQL URL")?;
    let hosts = options.get_hosts();
    if hosts.is_empty() || hosts.iter().any(|h| !matches!(h, Host::Tcp(_))) {
        return Err("PostgreSQL requires explicit TCP hosts".into());
    }
    let loopback = hosts.iter().all(|h| match h {
        Host::Tcp(host) => host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()),
        _ => false,
    }) && options.get_hostaddrs().iter().all(IpAddr::is_loopback);
    if options.get_ssl_mode() == SslMode::Disable && !loopback {
        return Err("PostgreSQL TLS is required".into());
    }
    if options.get_ssl_mode() != SslMode::Disable {
        options.ssl_mode(SslMode::Require);
    }
    options.connect_timeout(Duration::from_secs(5));
    options.target_session_attrs(TargetSessionAttrs::ReadWrite);
    let tls = native_tls::TlsConnector::new().map_err(|_| "PostgreSQL TLS unavailable")?;
    options
        .connect(postgres_native_tls::MakeTlsConnector::new(tls))
        .map_err(|_| "PostgreSQL connection unavailable".into())
}

type SchemaObject = (String, String, String);

fn ordered_schema<'a>(
    sqlite: &Connection,
    schema: &'a [SchemaObject],
) -> rusqlite::Result<Vec<&'a SchemaObject>> {
    let mut foreign_keys = sqlite.prepare(r#"SELECT "table" FROM pragma_foreign_key_list(?1)"#)?;
    let mut tables = Vec::new();
    for table in schema.iter().filter(|(kind, _, _)| kind == "table") {
        let dependencies = foreign_keys
            .query_map([&table.1], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        tables.push((table, dependencies));
    }
    let mut index_owner =
        sqlite.prepare("SELECT tbl_name FROM sqlite_master WHERE name=?1 AND type='index'")?;
    let indexes = schema
        .iter()
        .filter(|(kind, _, _)| kind == "index")
        .map(|index| {
            let table: String = index_owner.query_row([&index.1], |row| row.get(0))?;
            Ok((table, index))
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut created = std::collections::HashSet::new();
    let mut ordered = Vec::with_capacity(schema.len());
    while !tables.is_empty() {
        let index = tables
            .iter()
            .position(|(table, dependencies)| {
                dependencies
                    .iter()
                    .all(|name| name == &table.1 || created.contains(name.as_str()))
            })
            .ok_or(Error::InvalidQuery)?;
        let (table, _) = tables.remove(index);
        created.insert(table.1.as_str());
        ordered.push(table);
        ordered.extend(
            indexes
                .iter()
                .filter(|(owner, _)| owner == &table.1)
                .map(|(_, index)| *index),
        );
    }
    if ordered.len() != schema.len() {
        return Err(Error::InvalidQuery);
    }
    Ok(ordered)
}

pub(super) fn initialize_postgres(client: &mut Client) -> Result<(), String> {
    let err = || "PostgreSQL schema initialization failed".to_owned();
    let mut sqlite = Connection::open_in_memory().map_err(|_| err())?;
    Store::migrate_sqlite(&mut sqlite)?;
    let mut stmt = sqlite.prepare("SELECT type,name,sql FROM sqlite_master WHERE type IN ('table','index') AND sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY rowid").map_err(|_| err())?;
    let schema = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(|_| err())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| err())?;
    let mut tx = client.transaction().map_err(|_| err())?;
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(current_schema()::text, 7214901123142873))",
        &[],
    )
    .map_err(|_| err())?;
    let exists: bool = tx
        .query_one(
            "SELECT to_regclass('sluice_usage_backend') IS NOT NULL",
            &[],
        )
        .map_err(|_| err())?
        .get(0);
    if !exists {
        for (_, name, _) in &schema {
            let present: bool = tx
                .query_one("SELECT to_regclass($1) IS NOT NULL", &[name])
                .map_err(|_| err())?
                .get(0);
            if present {
                return Err("PostgreSQL schema already contains usage objects".into());
            }
        }
        for (kind, name, sql) in ordered_schema(&sqlite, &schema).map_err(|_| err())? {
            let mut ddl = sql.replace("INTEGER", "BIGINT").replace("BLOB", "BYTEA");
            if kind == "table" && name == "wallet_entries" {
                ddl = ddl.replace(
                    "id BIGINT PRIMARY KEY",
                    "id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY",
                );
            }
            tx.batch_execute(&ddl).map_err(|_| err())?;
        }
        tx.batch_execute("CREATE TABLE sluice_usage_backend(singleton BIGINT PRIMARY KEY, version BIGINT NOT NULL, uuid TEXT NOT NULL); CREATE TABLE sluice_migration_history(singleton BIGINT PRIMARY KEY, digest TEXT NOT NULL, row_count BIGINT NOT NULL); CREATE TABLE sluice_dispatch(request_id TEXT NOT NULL, attempt_index BIGINT NOT NULL, caller TEXT NOT NULL, alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL, model TEXT NOT NULL, dispatched_at BIGINT NOT NULL, PRIMARY KEY(request_id,attempt_index))").map_err(|_| err())?;
        tx.execute(
            "INSERT INTO sluice_usage_backend(singleton,version,uuid) VALUES(1,1,$1)",
            &[&uuid::Uuid::new_v4().to_string()],
        )
        .map_err(|_| err())?;
        tx.execute(
            "INSERT INTO usage_registry_identity(singleton,uuid) VALUES(1,$1)",
            &[&uuid::Uuid::new_v4().to_string()],
        )
        .map_err(|_| err())?;
    }
    let rows = tx
        .query(
            "SELECT singleton,version,uuid FROM sluice_usage_backend",
            &[],
        )
        .map_err(|_| err())?;
    if rows.len() != 1
        || rows[0].get::<_, i64>(0) != 1
        || rows[0].get::<_, i64>(1) != 1
        || !uuid::Uuid::parse_str(rows[0].get::<_, &str>(2))
            .is_ok_and(|id| id.to_string() == rows[0].get::<_, &str>(2))
    {
        return Err("unsupported PostgreSQL usage schema".into());
    }
    if exists {
        tx.batch_execute("CREATE TABLE IF NOT EXISTS user_announcement_reads (caller TEXT NOT NULL, announcement_id TEXT NOT NULL, read_at BIGINT NOT NULL, PRIMARY KEY(caller,announcement_id))")
            .map_err(|_| err())?;
    }
    let local_schema_exists: bool = tx
        .query_one(
            "SELECT to_regclass('sluice_local_auth_schema') IS NOT NULL",
            &[],
        )
        .map_err(|_| err())?
        .get(0);
    if !local_schema_exists {
        if exists {
            let ddl = super::local_auth::SCHEMA
                .replace("INTEGER", "BIGINT")
                .replace("BLOB", "BYTEA");
            tx.batch_execute(&ddl).map_err(|_| err())?;
        }
        tx.batch_execute("CREATE TABLE sluice_local_auth_schema (version BIGINT PRIMARY KEY NOT NULL); INSERT INTO sluice_local_auth_schema(version) VALUES(1)")
            .map_err(|_| err())?;
    }
    let local_versions = tx
        .query("SELECT version FROM sluice_local_auth_schema", &[])
        .map_err(|_| err())?;
    if local_versions.len() != 1 || local_versions[0].get::<_, i64>(0) != 1 {
        return Err("unsupported PostgreSQL local authentication schema".into());
    }
    let calls_schema_exists: bool = tx
        .query_one(
            "SELECT to_regclass('sluice_business_mcp_schema') IS NOT NULL",
            &[],
        )
        .map_err(|_| err())?
        .get(0);
    if !calls_schema_exists {
        if exists {
            let ddl = super::business_mcp::SCHEMA
                .replace("INTEGER", "BIGINT")
                .replace("BLOB", "BYTEA");
            tx.batch_execute(&ddl).map_err(|_| err())?;
        }
        tx.batch_execute("CREATE TABLE sluice_business_mcp_schema (version BIGINT PRIMARY KEY NOT NULL); INSERT INTO sluice_business_mcp_schema(version) VALUES(1)")
            .map_err(|_| err())?;
    }
    let call_versions = tx
        .query("SELECT version FROM sluice_business_mcp_schema", &[])
        .map_err(|_| err())?;
    if call_versions.len() != 1 || call_versions[0].get::<_, i64>(0) != 1 {
        return Err("unsupported PostgreSQL business MCP schema".into());
    }
    let relay_schema_exists: bool = tx
        .query_one("SELECT to_regclass('sluice_relay_schema') IS NOT NULL", &[])
        .map_err(|_| err())?
        .get(0);
    if !relay_schema_exists {
        if exists {
            let ddl = super::relay::SCHEMA
                .replace("INTEGER", "BIGINT")
                .replace("BLOB", "BYTEA");
            tx.batch_execute(&ddl).map_err(|_| err())?;
        }
        tx.batch_execute("CREATE TABLE sluice_relay_schema (version BIGINT PRIMARY KEY NOT NULL); INSERT INTO sluice_relay_schema(version) VALUES(1)")
            .map_err(|_| err())?;
    }
    let relay_versions = tx
        .query("SELECT version FROM sluice_relay_schema", &[])
        .map_err(|_| err())?;
    if relay_versions.len() != 1 || relay_versions[0].get::<_, i64>(0) != 1 {
        return Err("unsupported PostgreSQL relay schema".into());
    }
    // Schema snapshots carry no rows; seed the relay revision row on both paths.
    tx.batch_execute(super::relay::SEED).map_err(|_| err())?;
    tx.batch_execute("CREATE TABLE IF NOT EXISTS sluice_account_guards(caller TEXT NOT NULL,currency TEXT NOT NULL,PRIMARY KEY(caller,currency))").map_err(|_| err())?;
    for (kind, name, _) in &schema {
        if kind != "table" {
            continue;
        }
        verify_sqlite_shape(&mut tx, &sqlite, name)?;
    }
    for (name, columns, pk) in [
        (
            "sluice_local_auth_schema",
            vec![("version", "bigint")],
            vec!["version"],
        ),
        (
            "sluice_business_mcp_schema",
            vec![("version", "bigint")],
            vec!["version"],
        ),
        (
            "sluice_relay_schema",
            vec![("version", "bigint")],
            vec!["version"],
        ),
        (
            "sluice_usage_backend",
            vec![
                ("singleton", "bigint"),
                ("version", "bigint"),
                ("uuid", "text"),
            ],
            vec!["singleton"],
        ),
        (
            "sluice_migration_history",
            vec![
                ("singleton", "bigint"),
                ("digest", "text"),
                ("row_count", "bigint"),
            ],
            vec!["singleton"],
        ),
        (
            "sluice_dispatch",
            vec![
                ("request_id", "text"),
                ("attempt_index", "bigint"),
                ("caller", "text"),
                ("alias", "text"),
                ("upstream", "text"),
                ("account", "text"),
                ("model", "text"),
                ("dispatched_at", "bigint"),
            ],
            vec!["request_id", "attempt_index"],
        ),
        (
            "sluice_account_guards",
            vec![("caller", "text"), ("currency", "text")],
            vec!["caller", "currency"],
        ),
    ] {
        let columns: Vec<_> = columns
            .into_iter()
            .map(|(n, t)| (n.to_owned(), t.to_owned(), true))
            .collect();
        let pk: Vec<_> = pk.into_iter().map(str::to_owned).collect();
        verify_shape(&mut tx, name, &columns, &pk, &[])?;
    }
    tx.commit().map_err(|_| err())
}

pub(super) fn verify_resource_schema(
    tx: &mut postgres::Transaction<'_>,
    trusted_ddl: &str,
) -> Result<(), String> {
    let err = |_| "invalid PostgreSQL resource schema".to_owned();
    let sqlite = Connection::open_in_memory().map_err(err)?;
    sqlite.execute_batch(trusted_ddl).map_err(err)?;
    let mut statement = sqlite
        .prepare("SELECT name FROM sqlite_master WHERE type='table'")
        .map_err(err)?;
    let tables = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(err)?;
    for name in tables {
        verify_sqlite_shape(tx, &sqlite, &name)?;
    }
    Ok(())
}

fn verify_sqlite_shape(
    tx: &mut postgres::Transaction<'_>,
    sqlite: &Connection,
    name: &str,
) -> Result<(), String> {
    let err = || "incomplete PostgreSQL usage schema".to_owned();
    let mut cols = sqlite
        .prepare(&format!(
            "PRAGMA table_info(\"{}\")",
            name.replace('"', "\"\"")
        ))
        .map_err(|_| err())?;
    let expected = cols
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(5)?,
            ))
        })
        .map_err(|_| err())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| err())?;
    let mut pk: Vec<(i64, String)> = expected
        .iter()
        .filter(|(_, _, _, order)| *order > 0)
        .map(|(name, _, _, order)| (*order, name.clone()))
        .collect();
    pk.sort_by_key(|(order, _)| *order);
    let expected_columns = expected
        .iter()
        .map(|(name, ty, not_null, order)| {
            let ty = match ty.as_str() {
                "INTEGER" | "BIGINT" => "bigint",
                "TEXT" => "text",
                "BLOB" | "BYTEA" => "bytea",
                _ => "unsupported",
            };
            (name.clone(), ty.to_owned(), *not_null != 0 || *order > 0)
        })
        .collect::<Vec<_>>();
    let mut uniques = Vec::new();
    let mut indexes = sqlite
        .prepare(&format!(
            "PRAGMA index_list(\"{}\")",
            name.replace('"', "\"\"")
        ))
        .map_err(|_| err())?;
    let list = indexes
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .map_err(|_| err())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| err())?;
    for (index, unique, origin, partial) in list {
        if unique == 0 || origin == "pk" {
            continue;
        }
        let mut info = sqlite
            .prepare(&format!(
                "PRAGMA index_info(\"{}\")",
                index.replace('"', "\"\"")
            ))
            .map_err(|_| err())?;
        let columns = info
            .query_map([], |row| row.get::<_, String>(2))
            .map_err(|_| err())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| err())?;
        uniques.push((columns, partial != 0));
    }
    verify_shape(
        tx,
        name,
        &expected_columns,
        &pk.into_iter().map(|(_, n)| n).collect::<Vec<_>>(),
        &uniques,
    )
}

fn verify_shape(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    expected: &[(String, String, bool)],
    pk: &[String],
    uniques: &[(Vec<String>, bool)],
) -> Result<(), String> {
    let err = || "incomplete PostgreSQL usage schema".to_owned();
    let columns = tx.query("SELECT column_name::text,data_type::text,is_nullable::text FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1 ORDER BY ordinal_position", &[&table]).map_err(|_| err())?;
    if columns.len() != expected.len() {
        return Err(err());
    }
    for (row, (name, kind, not_null)) in columns.iter().zip(expected) {
        let (actual_name, actual_kind, nullable): (String, String, String) =
            (row.get(0), row.get(1), row.get(2));
        if actual_name != *name || actual_kind != *kind || (*not_null && nullable != "NO") {
            return Err(err());
        }
    }
    let indexes = tx.query("SELECT i.indisprimary,i.indpred IS NOT NULL,array_agg(a.attname::text ORDER BY keys.ordinality) FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace JOIN pg_catalog.pg_index i ON i.indrelid=t.oid JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS keys(attnum,ordinality) ON true JOIN pg_catalog.pg_attribute a ON a.attrelid=t.oid AND a.attnum=keys.attnum WHERE n.nspname=current_schema() AND t.relname=$1 AND i.indisunique AND i.indisvalid AND i.indisready GROUP BY i.indexrelid,i.indisprimary,(i.indpred IS NOT NULL)", &[&table]).map_err(|_| err())?;
    let decoded: Vec<(bool, bool, Vec<String>)> = indexes
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    if !decoded
        .iter()
        .any(|(primary, partial, columns)| *primary && !partial && columns == pk)
    {
        return Err(err());
    }
    for (columns, partial) in uniques {
        if !decoded.iter().any(|(primary, actual_partial, actual)| {
            !primary && actual_partial == partial && actual == columns
        }) {
            return Err(err());
        }
    }
    Ok(())
}

fn sqlite_error(error: postgres::Error) -> Error {
    let code = error.code().map(|v| v.code());
    let code = match code {
        Some("23505") => rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE,
        Some("23503") => rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY,
        Some("23502") => rusqlite::ffi::SQLITE_CONSTRAINT_NOTNULL,
        Some("40001" | "40P01" | "55P03") => rusqlite::ffi::SQLITE_BUSY,
        _ => rusqlite::ffi::SQLITE_ERROR,
    };
    Error::SqliteFailure(rusqlite::ffi::Error::new(code), None)
}

// Translate numbered placeholders only outside quoted SQL strings and identifiers.
fn placeholders(sql: &str) -> rusqlite::Result<String> {
    let mut chars = sql.chars().peekable();
    let mut out = String::with_capacity(sql.len());
    let mut quote = None;
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            out.push(c);
            if c == q {
                if chars.peek() == Some(&q) {
                    out.push(chars.next().unwrap());
                } else {
                    quote = None;
                }
            }
        } else if c == '\'' || c == '"' {
            quote = Some(c);
            out.push(c);
        } else if c == 'm' && chars.clone().take(4).eq("ax(?".chars()) {
            let mut look = chars.clone();
            for _ in 0..4 {
                look.next();
            }
            let mut digits = String::new();
            while look.clone().next().is_some_and(|c| c.is_ascii_digit()) {
                digits.push(look.next().ok_or(Error::InvalidQuery)?);
            }
            if digits.is_empty()
                || look.next() != Some(',')
                || !look.collect::<String>().starts_with("unixepoch())")
            {
                return Err(Error::InvalidQuery);
            }
            for _ in 0..(4 + digits.len() + 1 + "unixepoch())".len()) {
                chars.next();
            }
            out.push_str("GREATEST($");
            out.push_str(&digits);
            out.push_str(",floor(extract(epoch from clock_timestamp()))::bigint)");
        } else if c == '?' {
            if !chars.peek().is_some_and(char::is_ascii_digit) {
                return Err(Error::InvalidQuery);
            }
            out.push('$');
            while chars.peek().is_some_and(char::is_ascii_digit) {
                out.push(chars.next().unwrap());
            }
        } else if c == '$'
            || (c == '-' && chars.peek() == Some(&'-'))
            || (c == '/' && chars.peek() == Some(&'*'))
        {
            return Err(Error::InvalidQuery);
        } else {
            out.push(c);
        }
    }
    if quote.is_some() {
        return Err(Error::InvalidQuery);
    }
    Ok(out)
}

fn arguments(values: &[Value], types: &[Type]) -> rusqlite::Result<Vec<Box<dyn ToSql + Sync>>> {
    if values.len() != types.len() {
        return Err(Error::InvalidQuery);
    }
    values
        .iter()
        .zip(types)
        .map(|(v, t)| -> rusqlite::Result<Box<dyn ToSql + Sync>> {
            match v {
                Value::Null if *t == Type::TEXT || *t == Type::VARCHAR => {
                    Ok(Box::new(None::<String>))
                }
                Value::Null if *t == Type::INT8 => Ok(Box::new(None::<i64>)),
                Value::Null if *t == Type::INT4 => Ok(Box::new(None::<i32>)),
                Value::Null if *t == Type::BOOL => Ok(Box::new(None::<bool>)),
                Value::Null if *t == Type::BYTEA => Ok(Box::new(None::<Vec<u8>>)),
                Value::Null if *t == Type::FLOAT8 => Ok(Box::new(None::<f64>)),
                Value::Text(v) if *t == Type::TEXT || *t == Type::VARCHAR => {
                    Ok(Box::new(v.clone()))
                }
                Value::Integer(v) if *t == Type::INT8 => Ok(Box::new(*v)),
                Value::Integer(v) if *t == Type::INT4 => Ok(Box::new(
                    i32::try_from(*v).map_err(|_| Error::InvalidQuery)?,
                )),
                Value::Integer(v) if *t == Type::BOOL && (*v == 0 || *v == 1) => {
                    Ok(Box::new(*v == 1))
                }
                Value::Blob(v) if *t == Type::BYTEA => Ok(Box::new(v.clone())),
                Value::Real(v) if *t == Type::FLOAT8 => Ok(Box::new(*v)),
                _ => Err(Error::InvalidQuery),
            }
        })
        .collect()
}

pub(super) fn execute(client: &mut Client, sql: &str, values: &[Value]) -> rusqlite::Result<usize> {
    let statement = client.prepare(&placeholders(sql)?).map_err(sqlite_error)?;
    let args = arguments(values, statement.params())?;
    let refs: Vec<&(dyn ToSql + Sync)> = args.iter().map(|v| v.as_ref()).collect();
    let count = client.execute(&statement, &refs).map_err(sqlite_error)?;
    usize::try_from(count).map_err(|_| Error::InvalidQuery)
}

pub(super) fn query(
    client: &mut Client,
    sql: &str,
    values: &[Value],
) -> rusqlite::Result<Vec<Vec<Value>>> {
    let statement = client.prepare(&placeholders(sql)?).map_err(sqlite_error)?;
    let args = arguments(values, statement.params())?;
    let refs: Vec<&(dyn ToSql + Sync)> = args.iter().map(|v| v.as_ref()).collect();
    let rows = client.query(&statement, &refs).map_err(sqlite_error)?;
    rows.into_iter()
        .map(|row| {
            row.columns()
                .iter()
                .enumerate()
                .map(|(i, column)| -> rusqlite::Result<Value> {
                    macro_rules! read {
                        ($t:ty, $map:expr) => {
                            row.try_get::<_, Option<$t>>(i)
                                .map_err(sqlite_error)?
                                .map_or(Value::Null, $map)
                        };
                    }
                    let t = column.type_();
                    if *t == Type::TEXT || *t == Type::VARCHAR || *t == Type::NAME {
                        Ok(read!(String, Value::Text))
                    } else if *t == Type::INT8 {
                        Ok(read!(i64, Value::Integer))
                    } else if *t == Type::INT4 {
                        Ok(read!(i32, |v| Value::Integer(i64::from(v))))
                    } else if *t == Type::INT2 {
                        Ok(read!(i16, |v| Value::Integer(i64::from(v))))
                    } else if *t == Type::BOOL {
                        Ok(read!(bool, |v| Value::Integer(i64::from(v))))
                    } else if *t == Type::BYTEA {
                        Ok(read!(Vec<u8>, Value::Blob))
                    } else if *t == Type::FLOAT8 {
                        Ok(read!(f64, Value::Real))
                    } else {
                        Err(Error::InvalidQuery)
                    }
                })
                .collect()
        })
        .collect()
}

#[cfg(test)]
mod tests {

    #[test]
    fn schema_order_accounts_for_foreign_keys_added_by_sqlite_migrations() {
        let mut sqlite = rusqlite::Connection::open_in_memory().unwrap();
        super::Store::migrate_sqlite(&mut sqlite).unwrap();
        let mut statement = sqlite.prepare(
            "SELECT type,name,sql FROM sqlite_master WHERE type IN ('table','index') AND sql IS NOT NULL ORDER BY rowid"
        ).unwrap();
        let schema = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<super::SchemaObject>>>()
            .unwrap();
        let order = super::ordered_schema(&sqlite, &schema).unwrap();
        let budget = order
            .iter()
            .position(|entry| entry.1 == "budget_reservations")
            .unwrap();
        let subscriptions = order
            .iter()
            .position(|entry| entry.1 == "wallet_subscriptions")
            .unwrap();
        assert!(subscriptions < budget);
        let key_identity_index = order
            .iter()
            .position(|entry| {
                entry.0 == "index" && entry.2.contains("identity_keys(caller,team_id,member_id)")
            })
            .unwrap();
        let issued_keys = order
            .iter()
            .position(|entry| entry.1 == "identity_issued_keys")
            .unwrap();
        assert!(key_identity_index < issued_keys);
    }

    use super::placeholders;

    #[test]
    fn renders_time_guard_and_preserves_quoted_text() {
        assert_eq!(
            placeholders("SELECT max(?4,unixepoch()),'?4',?2").unwrap(),
            "SELECT GREATEST($4,floor(extract(epoch from clock_timestamp()))::bigint),'?4',$2"
        );
        assert!(placeholders("SELECT max(?4Xunixepoch())").is_err());
    }
}
