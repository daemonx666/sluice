use super::{UsageConfig, pg_driver};
use rusqlite::{
    Error, Result, ToSql, TransactionBehavior,
    types::{FromSql, FromSqlError, ToSqlOutput, Value, ValueRef},
};
use std::cell::{RefCell, RefMut};

// These advisory keys are scoped to the database and salted by its usage schema.
const MIGRATION_GATE: &str = "hashtextextended(current_schema()::text, 7214901123142871)";
const WRITE_GATE: &str = "hashtextextended(current_schema()::text, 7214901123142872)";

pub(crate) struct PgConnection {
    client: RefCell<Option<postgres::Client>>,
    config: UsageConfig,
    pub(crate) authority: String,
}

impl PgConnection {
    pub(crate) fn open(config: &UsageConfig) -> std::result::Result<Self, String> {
        let mut client = pg_driver::open_postgres(config)?;
        pg_driver::initialize_postgres(&mut client)?;
        let authority = Self::join(&mut client)?;
        Ok(Self {
            client: RefCell::new(Some(client)),
            config: config.clone(),
            authority,
        })
    }

    fn join(client: &mut postgres::Client) -> std::result::Result<String, String> {
        let unavailable = |_| "PostgreSQL usage authority unavailable".to_string();
        client.batch_execute(
            "SET lock_timeout='3s'; SET statement_timeout='5s'; SET idle_in_transaction_session_timeout='8s';",
        ).map_err(unavailable)?;
        let row = client.query_one(
            &format!("SELECT pg_try_advisory_lock_shared({MIGRATION_GATE}), uuid::text FROM sluice_usage_backend WHERE singleton=1 AND version=1"),
            &[],
        ).map_err(unavailable)?;
        if !row.try_get::<_, bool>(0).map_err(unavailable)? {
            return Err("PostgreSQL usage migration is in progress".into());
        }
        let id: String = row.try_get(1).map_err(unavailable)?;
        if uuid::Uuid::parse_str(&id).is_err() {
            return Err("invalid PostgreSQL usage authority".into());
        }
        Ok(id)
    }

    fn client(&self) -> Result<RefMut<'_, postgres::Client>> {
        let mut client = self.client.borrow_mut();
        if client.as_ref().is_none_or(postgres::Client::is_closed) {
            let mut replacement =
                pg_driver::open_postgres(&self.config).map_err(|_| Error::InvalidQuery)?;
            if Self::join(&mut replacement).map_err(|_| Error::InvalidQuery)? != self.authority {
                return Err(Error::InvalidQuery);
            }
            *client = Some(replacement);
        }
        Ok(RefMut::map(client, |current| {
            current.as_mut().expect("connected usage store")
        }))
    }

    fn finish(&self, sql: &str) -> Result<()> {
        // Never reconnect here. A disconnected transaction has an unknown outcome,
        // and COMMIT on a replacement session would give a false success.
        let mut active = self.client.borrow_mut();
        let result = active
            .as_mut()
            .ok_or(Error::InvalidQuery)?
            .batch_execute(sql)
            .map_err(|_| Error::InvalidQuery);
        if result.is_err() {
            *active = None;
        }
        result
    }

    pub(crate) fn init_resource(&self, ddl: &str) -> std::result::Result<(), String> {
        let unavailable = |_| "PostgreSQL resource schema unavailable".to_string();
        let mut client = self.client().map_err(unavailable)?;
        let mut tx = client
            .transaction()
            .map_err(|_| "PostgreSQL resource schema unavailable".to_string())?;
        tx.batch_execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(current_schema()::text, 7214901123142875))",
        ).map_err(|_| "PostgreSQL resource schema lock unavailable".to_string())?;
        tx.batch_execute(ddl)
            .map_err(|_| "PostgreSQL resource schema unavailable".to_string())?;
        pg_driver::verify_resource_schema(&mut tx, ddl)?;
        tx.commit()
            .map_err(|_| "PostgreSQL resource schema unavailable".to_string())
    }

    pub(crate) fn ready(&self) -> Result<bool> {
        let mut client = self.client()?;
        client.query_one(
            "SELECT EXISTS (SELECT 1 FROM sluice_usage_backend WHERE singleton=1 AND version=1 AND uuid=$1) AND NOT pg_is_in_recovery()",
            &[&self.authority],
        ).map_err(|_| Error::InvalidQuery)?.try_get(0).map_err(|_| Error::InvalidQuery)
    }
}

impl Drop for PgConnection {
    fn drop(&mut self) {
        if let Some(client) = self.client.get_mut().take() {
            if tokio::runtime::Handle::try_current().is_ok() {
                std::thread::spawn(move || drop(client));
            } else {
                drop(client);
            }
        }
    }
}

pub(crate) enum Connection {
    Sqlite(rusqlite::Connection),
    Postgres(Box<PgConnection>),
}

impl Connection {
    pub(crate) fn transaction(&mut self) -> Result<Transaction<'_>> {
        match self {
            Self::Sqlite(db) => db.transaction().map(Transaction::Sqlite),
            Self::Postgres(db) => PgTransaction::begin(db, None).map(Transaction::Postgres),
        }
    }

    pub(crate) fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>> {
        match self {
            Self::Sqlite(db) => db
                .transaction_with_behavior(behavior)
                .map(Transaction::Sqlite),
            Self::Postgres(db) => PgTransaction::begin(db, Some(false)).map(Transaction::Postgres),
        }
    }

    pub(crate) fn transaction_for_account(
        &mut self,
        caller: &str,
        currency: &str,
    ) -> Result<Transaction<'_>> {
        match self {
            Self::Sqlite(db) => db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map(Transaction::Sqlite),
            Self::Postgres(db) => {
                let tx = PgTransaction::begin(db, Some(true))?;
                {
                    let mut client = db.client.borrow_mut();
                    let client = client.as_mut().ok_or(Error::InvalidQuery)?;
                    client.execute(
                        "INSERT INTO sluice_account_guards(caller,currency) VALUES ($1,$2) ON CONFLICT DO NOTHING",
                        &[&caller, &currency],
                    ).map_err(|_| Error::InvalidQuery)?;
                    client.query_one(
                        "SELECT caller FROM sluice_account_guards WHERE caller=$1 AND currency=$2 FOR UPDATE",
                        &[&caller, &currency],
                    ).map_err(|_| Error::InvalidQuery)?;
                }
                Ok(Transaction::Postgres(tx))
            }
        }
    }

    pub(crate) fn dispatch_transaction(&mut self) -> Result<Option<Transaction<'_>>> {
        match self {
            Self::Sqlite(_) => Ok(None),
            Self::Postgres(db) => {
                PgTransaction::begin(db, Some(true)).map(|tx| Some(Transaction::Postgres(tx)))
            }
        }
    }
}

pub(crate) struct PgTransaction<'a> {
    db: &'a PgConnection,
    done: bool,
}

impl<'a> PgTransaction<'a> {
    fn begin(db: &'a PgConnection, writer: Option<bool>) -> Result<Self> {
        db.client()?
            .batch_execute(if writer.is_some() {
                "BEGIN"
            } else {
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
            })
            .map_err(|_| Error::InvalidQuery)?;
        let tx = Self { db, done: false };
        if let Some(shared) = writer {
            let function = if shared {
                "pg_advisory_xact_lock_shared"
            } else {
                "pg_advisory_xact_lock"
            };
            let mut active = db.client.borrow_mut();
            active
                .as_mut()
                .ok_or(Error::InvalidQuery)?
                .batch_execute(&format!("SELECT {function}({WRITE_GATE})"))
                .map_err(|_| Error::InvalidQuery)?;
        }
        Ok(tx)
    }

    fn commit(mut self) -> Result<()> {
        self.done = true;
        self.db.finish("COMMIT")
    }
}

impl Drop for PgTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.db.finish("ROLLBACK");
        }
    }
}

pub(crate) enum Transaction<'a> {
    Sqlite(rusqlite::Transaction<'a>),
    Postgres(PgTransaction<'a>),
}

impl Transaction<'_> {
    pub(crate) fn commit(self) -> Result<()> {
        match self {
            Self::Sqlite(tx) => tx.commit(),
            Self::Postgres(tx) => tx.commit(),
        }
    }
}

pub(crate) trait Params {
    fn into_values(self) -> Result<Vec<Value>>;
}

fn value(value: &dyn ToSql) -> Result<Value> {
    match value.to_sql()? {
        ToSqlOutput::Borrowed(value) => Ok(match value {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(value) => Value::Integer(value),
            ValueRef::Real(value) => Value::Real(value),
            ValueRef::Text(bytes) => Value::Text(
                std::str::from_utf8(bytes)
                    .map_err(|_| Error::InvalidQuery)?
                    .to_owned(),
            ),
            ValueRef::Blob(bytes) => Value::Blob(bytes.to_vec()),
        }),
        ToSqlOutput::Owned(value) => Ok(value),
        _ => Err(Error::InvalidQuery),
    }
}

impl<T: ToSql, const N: usize> Params for [T; N] {
    fn into_values(self) -> Result<Vec<Value>> {
        self.iter().map(|item| value(item)).collect()
    }
}

impl Params for &[&dyn ToSql] {
    fn into_values(self) -> Result<Vec<Value>> {
        self.iter().map(|item| value(*item)).collect()
    }
}

pub(crate) enum Row<'a> {
    Sqlite(&'a rusqlite::Row<'a>),
    Postgres(&'a [Value]),
}

impl Row<'_> {
    pub(crate) fn get<I: TryInto<usize>, T: FromSql>(&self, index: I) -> Result<T> {
        let index = index.try_into().map_err(|_| Error::InvalidColumnIndex(0))?;
        match self {
            Self::Sqlite(row) => row.get(index),
            Self::Postgres(row) => {
                let value = row.get(index).ok_or(Error::InvalidColumnIndex(index))?;
                let raw = ValueRef::from(value);
                T::column_result(raw).map_err(|error| match error {
                    FromSqlError::OutOfRange(value) => Error::IntegralValueOutOfRange(index, value),
                    other => {
                        Error::FromSqlConversionFailure(index, raw.data_type(), Box::new(other))
                    }
                })
            }
        }
    }
}

pub(crate) enum QuerySource<'a> {
    Sqlite(&'a rusqlite::Connection),
    Postgres(&'a PgConnection, bool),
}

impl QuerySource<'_> {
    fn client(db: &PgConnection, in_transaction: bool) -> Result<RefMut<'_, postgres::Client>> {
        if in_transaction {
            RefMut::filter_map(db.client.borrow_mut(), Option::as_mut)
                .map_err(|_| Error::InvalidQuery)
        } else {
            db.client()
        }
    }
}

pub(crate) enum Statement<'a> {
    Sqlite(rusqlite::Statement<'a>),
    Postgres(&'a PgConnection, bool, String),
}

impl Statement<'_> {
    pub(crate) fn execute(&mut self, params: impl Params) -> Result<usize> {
        let values = params.into_values()?;
        match self {
            Self::Sqlite(stmt) => stmt.execute(rusqlite::params_from_iter(values)),
            Self::Postgres(db, in_transaction, sql) => {
                let mut client = QuerySource::client(db, *in_transaction)?;
                pg_driver::execute(&mut client, sql, &values)
            }
        }
    }

    pub(crate) fn query_map<T>(
        &mut self,
        params: impl Params,
        mut map: impl FnMut(&Row<'_>) -> Result<T>,
    ) -> Result<std::vec::IntoIter<Result<T>>> {
        let values = params.into_values()?;
        let rows: Vec<_> = match self {
            Self::Sqlite(stmt) => stmt
                .query_map(rusqlite::params_from_iter(values), |row| {
                    map(&Row::Sqlite(row))
                })?
                .collect(),
            Self::Postgres(db, in_transaction, sql) => {
                let mut client = QuerySource::client(db, *in_transaction)?;
                pg_driver::query(&mut client, sql, &values)?
                    .iter()
                    .map(|row| map(&Row::Postgres(row)))
                    .collect()
            }
        };
        Ok(rows.into_iter())
    }
}

pub(crate) trait Queries {
    fn source(&self) -> QuerySource<'_>;

    fn resource_now(&self) -> Result<i64> {
        if self.is_postgres() {
            self.query_row(
                "SELECT floor(extract(epoch from clock_timestamp()))::bigint",
                rusqlite::params![],
                |row| row.get(0),
            )
        } else {
            crate::auth::unix_seconds()
                .and_then(|seconds| i64::try_from(seconds).ok())
                .ok_or(Error::InvalidQuery)
        }
    }

    fn is_postgres(&self) -> bool {
        matches!(self.source(), QuerySource::Postgres(..))
    }

    fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        self.prepare(sql)?.execute(params)
    }

    fn prepare(&self, sql: &str) -> Result<Statement<'_>> {
        match self.source() {
            QuerySource::Sqlite(db) => db.prepare(sql).map(Statement::Sqlite),
            QuerySource::Postgres(db, in_transaction) => {
                Ok(Statement::Postgres(db, in_transaction, sql.to_owned()))
            }
        }
    }

    fn query_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        map: impl FnOnce(&Row<'_>) -> Result<T>,
    ) -> Result<T> {
        let values = params.into_values()?;
        match self.source() {
            QuerySource::Sqlite(db) => {
                db.query_row(sql, rusqlite::params_from_iter(values), |row| {
                    map(&Row::Sqlite(row))
                })
            }
            QuerySource::Postgres(db, in_transaction) => {
                let mut client = QuerySource::client(db, in_transaction)?;
                let rows = pg_driver::query(&mut client, sql, &values)?;
                map(&Row::Postgres(
                    rows.first().ok_or(Error::QueryReturnedNoRows)?,
                ))
            }
        }
    }
}

impl Queries for Connection {
    fn source(&self) -> QuerySource<'_> {
        match self {
            Self::Sqlite(db) => QuerySource::Sqlite(db),
            Self::Postgres(db) => QuerySource::Postgres(db, false),
        }
    }
}

impl Queries for Transaction<'_> {
    fn source(&self) -> QuerySource<'_> {
        match self {
            Self::Sqlite(tx) => QuerySource::Sqlite(tx),
            Self::Postgres(tx) => QuerySource::Postgres(tx.db, true),
        }
    }
}
