mod budget;
mod business_mcp;
pub(crate) mod database;
mod dispatch;
mod extensions;
mod identity;
mod identity_issued_keys;
mod identity_login;
mod identity_roles;
mod local_auth;
mod local_auth_recovery;
mod local_auth_security;
mod local_auth_store;
mod orders;
mod pg_driver;
mod pg_migrate;
mod preferences;
mod provider_bills;
mod referrals;
mod refunds;
mod relay;
mod subscriptions;
mod vouchers;
mod wallet;
pub use budget::{BudgetConfig, BudgetError, BudgetPolicy, ReserveOptions};
pub(crate) use business_mcp::{CallIntent, CallOutcome};
use database::{Connection, PgConnection, Queries, Row};
pub(crate) use dispatch::DispatchIntent;
pub(crate) use extensions::{ExtensionError, ExtensionSpec};
pub use identity::IdentityError;
pub(crate) use identity::{valid_identity_caller, valid_identity_id};
pub(crate) use identity_issued_keys::{IssueKey, KeyOwner, MAX_ISSUED_KEY_DAYS};
pub use identity_login::{LoginSession, VerifiedLogin};
pub use identity_roles::TeamRole;
pub(crate) use local_auth_store::{ChallengeStart, PasswordRecord, TotpCompletion};
pub(crate) use orders::{CheckoutState, CheckoutUpdate, OrderError};
pub(crate) use preferences::Preferences;
pub use provider_bills::{ProviderBillError, ProviderBillInput};
pub(crate) use referrals::ReferralError;
pub(crate) use refunds::{RefundError, RefundState, RefundUpdate};
pub(crate) use relay::{
    DirectoryError, NewUser, RELAY_PAGE, RelayStoreError, SettingWrite, UserPatch,
};
use rusqlite::{OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
pub(crate) use subscriptions::SubscriptionError;
use tokio::sync::{mpsc, oneshot};
pub(crate) use vouchers::{VoucherError, VoucherSpec};
pub(crate) use wallet::WalletError;

const QUEUE_CAPACITY: usize = 4096;
const MAX_QUERY: usize = 1000;
const MAX_QUOTE_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Deserialize, Default, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Backend {
    #[default]
    Sqlite,
    Postgres,
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UsageConfig {
    #[serde(default)]
    backend: Backend,
    #[serde(default)]
    pub path: PathBuf,
    pub postgres_url_env: Option<String>,
    #[serde(default)]
    pub shared_local: bool,
    #[serde(default)]
    pub pause_billable: bool,
    #[serde(default)]
    pub pricing: Option<crate::pricing::Pricing>,
    #[serde(default)]
    pub budget: Option<BudgetConfig>,
    pub wallet: Option<wallet::WalletConfig>,
    pub subscriptions: Option<subscriptions::SubscriptionConfig>,
    pub referrals: Option<referrals::ReferralConfig>,
}

impl UsageConfig {
    pub fn postgres_enabled(&self) -> bool {
        self.backend == Backend::Postgres
    }

    pub fn shared_authority(&self) -> bool {
        self.shared_local || self.postgres_enabled()
    }

    pub fn validate(&self) -> Result<(), String> {
        let path = self.path.as_os_str();
        if self.postgres_enabled() {
            if self.shared_local
                || !path.is_empty()
                || self.postgres_url_env.as_ref().is_none_or(|name| {
                    name.is_empty() || name.contains(['=', '\0']) || name.trim() != name
                })
            {
                return Err(
                    "PostgreSQL usage requires a URL environment variable and no SQLite settings"
                        .into(),
                );
            }
        } else if self.postgres_url_env.is_some()
            || path.is_empty()
            || path
                .to_str()
                .is_some_and(|s| s.trim().is_empty() || s == ":memory:" || s.starts_with("file:"))
        {
            return Err(
                "SQLite usage requires a persistent file path and no PostgreSQL settings".into(),
            );
        }
        if let Some(pricing) = &self.pricing {
            pricing.validate()?;
        }
        if let Some(budget) = &self.budget {
            budget.validate()?;
            if self.pricing.is_none() {
                return Err("usage budget requires pricing".into());
            }
        }
        if let Some(wallet) = &self.wallet {
            wallet.validate()?;
            if self.pricing.is_none() {
                return Err("usage wallet requires pricing".into());
            }
            if !wallet.callers.is_empty() {
                let budget = self
                    .budget
                    .as_ref()
                    .ok_or("usage wallet requires a budget")?;
                if wallet
                    .callers
                    .iter()
                    .any(|id| !budget.callers.contains_key(id))
                {
                    return Err("each wallet caller must have a budget policy".into());
                }
            }
        }
        if let Some(subscriptions) = &self.subscriptions {
            subscriptions.validate()?;
            let wallet = self
                .wallet
                .as_ref()
                .ok_or("subscriptions require a wallet")?;
            if !subscriptions.required_callers.is_subset(&wallet.callers) {
                return Err("each subscription caller must have a wallet policy".into());
            }
        }
        if let Some(referrals) = &self.referrals {
            referrals.validate()?;
            if self.wallet.is_none() {
                return Err("referrals require a wallet".into());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AttemptRecord {
    pub index: usize,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub reason: String,
    pub status: Option<u16>,
    pub dispatched: bool,
    #[serde(skip)]
    pub(crate) confirmed_not_dispatched: bool,
    pub cost: Option<crate::pricing::Quote>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UsageRecord {
    pub request_id: String,
    pub caller: String,
    pub alias: String,
    pub protocol: String,
    pub outcome: String,
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub status: u16,
    pub started_at: u64,
    pub duration_ms: u64,
    pub first_byte_ms: Option<u64>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
    pub currency: Option<String>,
    pub charge: Option<crate::pricing::Quote>,
    pub upstream_cost_micros: Option<u64>,
    pub attempts: Vec<AttemptRecord>,
}

enum Command {
    Record(Box<UsageRecord>, Option<oneshot::Sender<Result<(), ()>>>),
    Flush(oneshot::Sender<()>),
}

pub struct UsagePermit {
    permit: mpsc::OwnedPermit<Command>,
    durable: bool,
}

impl UsagePermit {
    pub fn require_durable(&mut self) {
        self.durable = true;
    }

    pub fn send(self, row: UsageRecord) -> Option<oneshot::Receiver<Result<(), ()>>> {
        let (sent, received) = if self.durable {
            let (sent, received) = oneshot::channel();
            (Some(sent), Some(received))
        } else {
            (None, None)
        };
        self.permit.send(Command::Record(Box::new(row), sent));
        received
    }
}

#[derive(Clone)]
pub struct Store {
    sender: mpsc::Sender<Command>,
    connection: Arc<Mutex<Connection>>,
    failed: Arc<AtomicBool>,
    recovery: Arc<Mutex<Option<WriteRecovery>>>,
    authority_fingerprint: Option<String>,
    postgres: bool,
}

const RETRY_INITIAL: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WriteRecovery {
    pub request_id: String,
    pub failed_at: u64,
    pub retries: u64,
}

/// Owns the single ledger connection writer. A failed write fails the store
/// closed (readiness false, new reservations refused) but does not end the
/// thread: the same record is retried with backoff, and `write_record` treats
/// an already committed request as written, so an unknown COMMIT outcome is
/// never charged twice. Records queued behind it are kept and written after.
struct Writer {
    connection: Arc<Mutex<Connection>>,
    failed: Arc<AtomicBool>,
    recovery: Arc<Mutex<Option<WriteRecovery>>>,
    retry: Duration,
}

impl Writer {
    fn run(self, mut receiver: mpsc::Receiver<Command>) {
        while let Some(command) = receiver.blocking_recv() {
            match command {
                Command::Record(mut record, completion) => {
                    let result = self.write(&mut record);
                    // A waiting request learns the outcome of the first attempt only;
                    // it must not hang for the length of an outage.
                    if let Some(completion) = completion {
                        let _ = completion.send(result);
                    }
                    if result.is_err() && !self.recover(&receiver, &mut record) {
                        return;
                    }
                }
                Command::Flush(done) => {
                    let _ = done.send(());
                }
            }
        }
    }

    fn write(&self, record: &mut UsageRecord) -> Result<(), ()> {
        self.connection
            .lock()
            .map_err(|_| ())
            .and_then(|mut conn| write_record(&mut conn, record))
    }

    fn set_recovery(&self, state: Option<WriteRecovery>) {
        if let Ok(mut current) = self.recovery.lock() {
            *current = state;
        }
    }

    /// Returns false only when every sender is gone while retrying (shutdown).
    fn recover(&self, receiver: &mpsc::Receiver<Command>, record: &mut UsageRecord) -> bool {
        self.failed.store(true, Ordering::Release);
        let failed_at = crate::auth::unix_seconds().unwrap_or_default();
        tracing::error!(event = "usage_store_write_failed", request_id = %record.request_id);
        let mut delay = self.retry;
        let mut retries = 0u64;
        loop {
            self.set_recovery(Some(WriteRecovery {
                request_id: record.request_id.clone(),
                failed_at,
                retries,
            }));
            std::thread::sleep(delay);
            if receiver.is_closed() {
                tracing::error!(event = "usage_store_write_abandoned", request_id = %record.request_id, retries);
                return false;
            }
            retries += 1;
            if self.write(record).is_ok() {
                break;
            }
            tracing::warn!(event = "usage_store_write_retry_failed", request_id = %record.request_id, retries);
            delay = (delay * 2).min(RETRY_MAX);
        }
        self.set_recovery(None);
        self.failed.store(false, Ordering::Release);
        tracing::info!(event = "usage_store_write_recovered", request_id = %record.request_id, retries);
        true
    }
}

#[cfg(unix)]
fn local_fingerprint(path: &std::path::Path, uuid: &uuid::Uuid) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    use std::{
        fmt::Write,
        os::unix::{ffi::OsStrExt, fs::MetadataExt},
    };
    let canonical_path = std::fs::canonicalize(path)
        .map_err(|_| "cannot identify shared local usage database".to_owned())?;
    let metadata = std::fs::metadata(&canonical_path)
        .map_err(|_| "cannot identify shared local usage database".to_owned())?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(
            "shared local usage database requires one regular file with no hard links".into(),
        );
    }
    let mut hash = Sha256::new();
    hash.update(b"sluice-shared-local-usage-v1\0");
    hash.update(uuid.as_bytes());
    hash.update(metadata.dev().to_be_bytes());
    hash.update(metadata.ino().to_be_bytes());
    hash.update(canonical_path.as_os_str().as_bytes());
    let mut output = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut output, "{byte:02x}")
            .map_err(|_| "cannot identify shared local usage database".to_owned())?;
    }
    Ok(output)
}

#[cfg(not(unix))]
fn local_fingerprint(_path: &std::path::Path, _uuid: &uuid::Uuid) -> Result<String, String> {
    Err("shared local usage database requires Unix".into())
}

pub(crate) fn import_postgres(
    config: &UsageConfig,
    source: &std::path::Path,
) -> Result<usize, String> {
    pg_migrate::import(config, source)
}

pub(crate) fn import_resource_postgres(
    config: &UsageConfig,
    kind: &str,
    source: &std::path::Path,
) -> Result<usize, String> {
    pg_migrate::import_resource(config, kind, source)
}

impl Store {
    fn open_sqlite(config: &UsageConfig) -> Result<rusqlite::Connection, String> {
        #[cfg(unix)]
        if config.shared_local
            && let Ok(metadata) = std::fs::metadata(&config.path)
            && std::os::unix::fs::MetadataExt::nlink(&metadata) != 1
        {
            return Err(
                "shared local usage database requires one regular file with no hard links".into(),
            );
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut connection = rusqlite::Connection::open_with_flags(&config.path, flags)
            .map_err(|_| "failed to open usage store".to_string())?;
        connection
            .busy_timeout(Duration::from_secs(3))
            .map_err(|_| "failed to configure usage store".to_string())?;
        connection
            .pragma_update(None, "foreign_keys", true)
            .map_err(|_| "failed to configure usage store".to_string())?;
        Self::migrate_sqlite(&mut connection)?;
        Ok(connection)
    }

    fn migrate_sqlite(connection: &mut rusqlite::Connection) -> Result<(), String> {
        connection
            .pragma_update(None, "foreign_keys", true)
            .map_err(|_| "failed to configure usage store".to_owned())?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| "failed to lock usage store".to_string())?;
        let version: i64 = tx
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|_| "failed to read usage store version".to_string())?;
        match version {
            0 => tx.execute_batch("CREATE TABLE usage_requests (
                request_id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, alias TEXT NOT NULL,
                protocol TEXT NOT NULL, outcome TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,
                model TEXT NOT NULL, status INTEGER NOT NULL, started_at INTEGER NOT NULL,
                duration_ms INTEGER NOT NULL, first_byte_ms INTEGER, prompt_tokens INTEGER,
                completion_tokens INTEGER, total_tokens INTEGER
            );
            CREATE INDEX usage_caller_time ON usage_requests(caller, started_at DESC, request_id DESC);
            CREATE TABLE usage_attempts (
                request_id TEXT NOT NULL REFERENCES usage_requests(request_id), attempt_index INTEGER NOT NULL,
                upstream TEXT NOT NULL, account TEXT NOT NULL, model TEXT NOT NULL, reason TEXT NOT NULL,
                status INTEGER, dispatched INTEGER NOT NULL, PRIMARY KEY(request_id, attempt_index)
            );
            PRAGMA user_version = 1;").map_err(|_| "failed to migrate usage store".to_string())?,
            1..=22 => {
                tx.prepare("SELECT request_id FROM usage_requests LIMIT 0")
                    .and_then(|_|tx.prepare("SELECT request_id FROM usage_attempts LIMIT 0"))
                    .map_err(|_|"usage store is not a usage database".to_owned())?;
            },
            _ => return Err("unsupported usage store version".into()),
        }
        if version <= 1 {
            tx.execute_batch(
                "ALTER TABLE usage_requests ADD COLUMN cached_input_tokens INTEGER;
                ALTER TABLE usage_requests ADD COLUMN currency TEXT;
                ALTER TABLE usage_requests ADD COLUMN charge_json TEXT;
                ALTER TABLE usage_requests ADD COLUMN upstream_cost_micros INTEGER;
                ALTER TABLE usage_attempts ADD COLUMN cost_json TEXT;
                PRAGMA user_version = 2;",
            )
            .map_err(|_| "failed to migrate usage store".to_string())?;
        }
        if version <= 2 {
            budget::migrate(&tx).map_err(|_| "failed to migrate budget store".to_owned())?;
            tx.pragma_update(None, "user_version", 3)
                .map_err(|_| "failed to advance budget schema".to_owned())?;
        }
        if version <= 3 {
            wallet::migrate(&tx).map_err(|_| "failed to migrate wallet store".to_owned())?;
            tx.pragma_update(None, "user_version", 4)
                .map_err(|_| "failed to advance wallet schema".to_owned())?;
        }
        if version <= 4 {
            orders::migrate(&tx).map_err(|_| "failed to migrate wallet orders".to_owned())?;
            tx.pragma_update(None, "user_version", 5)
                .map_err(|_| "failed to advance order schema".to_owned())?;
        }
        if version <= 5 {
            refunds::migrate(&tx).map_err(|_| "failed to migrate wallet refunds".to_owned())?;
            tx.pragma_update(None, "user_version", 6)
                .map_err(|_| "failed to advance refund schema".to_owned())?;
        }
        if version <= 6 {
            subscriptions::migrate(&tx)
                .map_err(|_| "failed to migrate subscriptions".to_owned())?;
            tx.pragma_update(None, "user_version", 7)
                .map_err(|_| "failed to advance subscription schema".to_owned())?;
        }
        if version <= 7 {
            vouchers::migrate(&tx).map_err(|_| "failed to migrate vouchers".to_owned())?;
            tx.pragma_update(None, "user_version", 8)
                .map_err(|_| "failed to advance voucher schema".to_owned())?;
        }
        if version <= 8 {
            referrals::migrate(&tx).map_err(|_| "failed to migrate referrals".to_owned())?;
            tx.pragma_update(None, "user_version", 9)
                .map_err(|_| "failed to advance referral schema".to_owned())?;
        }
        if version <= 9 {
            preferences::migrate(&tx).map_err(|_| "failed to migrate preferences".to_owned())?;
            tx.pragma_update(None, "user_version", 10)
                .map_err(|_| "failed to advance preferences schema".to_owned())?;
        }
        if version <= 10 {
            extensions::migrate(&tx).map_err(|_| "failed to migrate extensions".to_owned())?;
            tx.pragma_update(None, "user_version", 11)
                .map_err(|_| "failed to advance extension schema".to_owned())?;
        }
        if version <= 11 {
            identity::migrate(&tx).map_err(|_| "failed to migrate identity".to_owned())?;
            tx.pragma_update(None, "user_version", 12)
                .map_err(|_| "failed to advance identity schema".to_owned())?;
        }
        if version <= 12 {
            identity_login::migrate(&tx)
                .map_err(|_| "failed to migrate identity login".to_owned())?;
            tx.pragma_update(None, "user_version", 13)
                .map_err(|_| "failed to advance identity login schema".to_owned())?;
        }
        if version <= 13 {
            identity_issued_keys::migrate(&tx)
                .map_err(|_| "failed to migrate issued keys".to_owned())?;
            tx.pragma_update(None, "user_version", 14)
                .map_err(|_| "failed to advance issued key schema".to_owned())?;
        }
        if version <= 14 {
            identity_roles::migrate(&tx)
                .map_err(|_| "failed to migrate identity roles".to_owned())?;
            tx.pragma_update(None, "user_version", 15)
                .map_err(|_| "failed to advance identity roles schema".to_owned())?;
        }
        if version <= 15 {
            tx.execute_batch(
                "ALTER TABLE usage_requests ADD COLUMN cache_write_input_tokens INTEGER;",
            )
            .map_err(|_| "failed to migrate cache write usage".to_owned())?;
            tx.pragma_update(None, "user_version", 16)
                .map_err(|_| "failed to advance cache write usage schema".to_owned())?;
        }
        if version <= 16 {
            provider_bills::migrate(&tx)
                .map_err(|_| "failed to migrate provider bills".to_owned())?;
            tx.pragma_update(None, "user_version", 17)
                .map_err(|_| "failed to advance provider bills schema".to_owned())?;
        }
        if version <= 17 {
            tx.execute_batch("CREATE TABLE usage_registry_identity (singleton INTEGER PRIMARY KEY NOT NULL, uuid TEXT NOT NULL);")
                .map_err(|_| "failed to migrate usage identity".to_owned())?;
            tx.execute(
                "INSERT INTO usage_registry_identity(singleton,uuid) VALUES(1,?1)",
                [uuid::Uuid::new_v4().to_string()],
            )
            .map_err(|_| "failed to initialize usage identity".to_owned())?;
            tx.pragma_update(None, "user_version", 18)
                .map_err(|_| "failed to advance usage identity schema".to_owned())?;
        }
        if version <= 18 {
            preferences::migrate_announcement_reads(&tx)
                .map_err(|_| "failed to migrate announcement reads".to_owned())?;
            tx.pragma_update(None, "user_version", 19)
                .map_err(|_| "failed to advance announcement reads schema".to_owned())?;
        }
        if version <= 19 {
            local_auth::migrate(&tx)
                .map_err(|_| "failed to migrate local authentication".to_owned())?;
            tx.pragma_update(None, "user_version", 20)
                .map_err(|_| "failed to advance local authentication schema".to_owned())?;
        }
        if version <= 20 {
            business_mcp::migrate(&tx)
                .map_err(|_| "failed to migrate business MCP calls".to_owned())?;
            tx.pragma_update(None, "user_version", 21)
                .map_err(|_| "failed to advance business MCP calls schema".to_owned())?;
        }
        if version <= 21 {
            relay::migrate(&tx).map_err(|_| "failed to migrate relay settings".to_owned())?;
            tx.pragma_update(None, "user_version", 22)
                .map_err(|_| "failed to advance relay schema".to_owned())?;
        }
        let identity: (i64, String) = tx
            .query_row(
                "SELECT singleton,uuid FROM usage_registry_identity WHERE singleton=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|_| "invalid usage identity".to_owned())?;
        let identity_count: i64 = tx
            .query_row("SELECT COUNT(*) FROM usage_registry_identity", [], |row| {
                row.get(0)
            })
            .map_err(|_| "invalid usage identity".to_owned())?;
        let db_uuid =
            uuid::Uuid::parse_str(&identity.1).map_err(|_| "invalid usage identity".to_owned())?;
        if identity.0 != 1 || identity_count != 1 || db_uuid.to_string() != identity.1 {
            return Err("invalid usage identity".into());
        }
        tx.commit()
            .map_err(|_| "failed to commit usage store migration".to_string())?;
        Ok(())
    }

    pub fn open(config: &UsageConfig) -> Result<Self, String> {
        config.validate()?;
        let (connection, authority_fingerprint) = if config.postgres_enabled() {
            let db = PgConnection::open(config)?;
            use sha2::{Digest, Sha256};
            use std::fmt::Write as _;
            let mut fingerprint = String::with_capacity(64);
            for byte in Sha256::digest(format!("sluice-postgres-usage-v1:{}", db.authority)) {
                write!(&mut fingerprint, "{byte:02x}").expect("format usage authority");
            }
            (Connection::Postgres(Box::new(db)), Some(fingerprint))
        } else {
            let db = Self::open_sqlite(config)?;
            let fingerprint = if config.shared_local {
                let id: String = db
                    .query_row(
                        "SELECT uuid FROM usage_registry_identity WHERE singleton=1",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|_| "invalid usage identity".to_string())?;
                let id =
                    uuid::Uuid::parse_str(&id).map_err(|_| "invalid usage identity".to_string())?;
                Some(local_fingerprint(&config.path, &id)?)
            } else {
                None
            };
            (Connection::Sqlite(db), fingerprint)
        };
        let connection = Arc::new(Mutex::new(connection));
        let failed = Arc::new(AtomicBool::new(false));
        let recovery = Arc::new(Mutex::new(None));
        let (sender, receiver) = mpsc::channel::<Command>(QUEUE_CAPACITY);
        let writer = Writer {
            connection: Arc::clone(&connection),
            failed: Arc::clone(&failed),
            recovery: Arc::clone(&recovery),
            retry: RETRY_INITIAL,
        };
        std::thread::Builder::new()
            .name("usage-writer".into())
            .spawn(move || writer.run(receiver))
            .map_err(|_| "failed to start usage store writer".to_string())?;
        Ok(Self {
            sender,
            connection,
            failed,
            recovery,
            authority_fingerprint,
            postgres: config.postgres_enabled(),
        })
    }

    /// The record the writer is retrying after a failed write, if any. While it
    /// is set the store reports not ready and refuses new billable work.
    pub fn write_recovery(&self) -> Option<WriteRecovery> {
        self.recovery.lock().ok().and_then(|state| state.clone())
    }

    pub fn authority_fingerprint(&self) -> Option<&str> {
        self.authority_fingerprint.as_deref()
    }

    pub fn postgres_enabled(&self) -> bool {
        self.postgres
    }

    pub async fn ready(&self) -> bool {
        if self.failed.load(Ordering::Acquire) {
            return false;
        }
        if !self.postgres {
            return true;
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            connection
                .lock()
                .is_ok_and(|connection| match &*connection {
                    Connection::Postgres(connection) => connection.ready().unwrap_or(false),
                    Connection::Sqlite(_) => false,
                })
        })
        .await
        .unwrap_or(false)
    }

    pub async fn reserve(&self) -> Result<UsagePermit, ()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        let permit = self.sender.clone().reserve_owned().await.map_err(|_| ())?;
        if self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        Ok(UsagePermit {
            permit,
            durable: self.postgres,
        })
    }

    pub async fn flush(&self) -> Result<(), ()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(());
        }
        let (done, wait) = oneshot::channel();
        self.sender
            .send(Command::Flush(done))
            .await
            .map_err(|_| ())?;
        wait.await.map_err(|_| ())
    }

    pub async fn query(
        &self,
        caller: &str,
        request_id: Option<String>,
        after: Option<u64>,
        before: Option<u64>,
        limit: usize,
    ) -> Result<Vec<UsageRecord>, ()> {
        if caller.is_empty()
            || !(1..=MAX_QUERY).contains(&limit)
            || self.failed.load(Ordering::Acquire)
        {
            return Err(());
        }
        let after = after.map(i64::try_from).transpose().map_err(|_| ())?;
        let before = before.map(i64::try_from).transpose().map_err(|_| ())?;
        if matches!((after, before), (Some(a), Some(b)) if a >= b) {
            return Err(());
        }
        let connection = Arc::clone(&self.connection);
        let caller = caller.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| ())?;
            let mut stmt = conn.prepare("SELECT request_id, caller, alias, protocol, outcome, upstream, account, model, status, started_at, duration_ms, first_byte_ms, prompt_tokens, completion_tokens, total_tokens, cached_input_tokens, currency, charge_json, upstream_cost_micros, cache_write_input_tokens
                FROM usage_requests WHERE caller = ?1 AND (CAST(?2 AS TEXT) IS NULL OR request_id = ?2)
                AND (CAST(?3 AS BIGINT) IS NULL OR started_at >= ?3) AND (CAST(?4 AS BIGINT) IS NULL OR started_at < ?4)
                ORDER BY started_at DESC, request_id DESC LIMIT ?5").map_err(|_| ())?;
            let rows = stmt.query_map(params![caller, request_id, after, before, limit as i64], request_row).map_err(|_| ())?;
            let mut results = Vec::new();
            let mut attempts = conn.prepare("SELECT attempt_index, upstream, account, model, reason, status, dispatched, cost_json FROM usage_attempts WHERE request_id = ?1 ORDER BY attempt_index ASC").map_err(|_| ())?;
            for row in rows {
                let mut record = row.map_err(|_| ())?;
                let rows = attempts.query_map([&record.request_id], |r| Ok(AttemptRecord {
                    index: read_number(r,0)?,
                    upstream: r.get(1)?,
                    account: r.get(2)?,
                    model: r.get(3)?,
                    reason: r.get(4)?,
                    status: r.get(5)?,
                    dispatched: r.get(6)?,
                    confirmed_not_dispatched: false,
                    cost: read_quote(r, 7)?,
                })).map_err(|_| ())?;
                record.attempts = rows.collect::<rusqlite::Result<Vec<_>>>().map_err(|_| ())?;
                results.push(record);
            }
            Ok(results)
        }).await.map_err(|_| ())?
    }
}

fn read_number<T: TryFrom<i64>>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    let value: i64 = row.get(index)?;
    T::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn read_optional(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| {
            u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
        })
        .transpose()
}

fn read_quote(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<crate::pricing::Quote>> {
    row.get::<_, Option<String>>(index)?
        .map(|value| {
            if value.len() > MAX_QUOTE_BYTES {
                return Err(rusqlite::Error::FromSqlConversionFailure(
                    index,
                    rusqlite::types::Type::Text,
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "quote too large",
                    )),
                ));
            }
            serde_json::from_str(&value).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    index,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })
        .transpose()
}

fn encode_quote(quote: Option<&crate::pricing::Quote>) -> Result<Option<String>, ()> {
    let value = quote
        .map(serde_json::to_string)
        .transpose()
        .map_err(|_| ())?;
    if value
        .as_ref()
        .is_some_and(|value| value.len() > MAX_QUOTE_BYTES)
    {
        return Err(());
    }
    Ok(value)
}

fn request_row(row: &Row<'_>) -> rusqlite::Result<UsageRecord> {
    Ok(UsageRecord {
        request_id: row.get(0)?,
        caller: row.get(1)?,
        alias: row.get(2)?,
        protocol: row.get(3)?,
        outcome: row.get(4)?,
        upstream: row.get(5)?,
        account: row.get(6)?,
        model: row.get(7)?,
        status: row.get(8)?,
        started_at: read_number(row, 9)?,
        duration_ms: read_number(row, 10)?,
        first_byte_ms: read_optional(row, 11)?,
        prompt_tokens: read_optional(row, 12)?,
        completion_tokens: read_optional(row, 13)?,
        total_tokens: read_optional(row, 14)?,
        cached_input_tokens: read_optional(row, 15)?,
        currency: row.get(16)?,
        charge: read_quote(row, 17)?,
        upstream_cost_micros: read_optional(row, 18)?,
        cache_write_input_tokens: read_optional(row, 19)?,
        attempts: Vec::new(),
    })
}

fn write_record(conn: &mut Connection, record: &mut UsageRecord) -> Result<(), ()> {
    if record.request_id.is_empty() || record.caller.is_empty() {
        return Err(());
    }
    let number = |n: u64| i64::try_from(n).map_err(|_| ());
    let optional = |n: Option<u64>| n.map(number).transpose();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| ())?;
    // A retry after an unknown COMMIT outcome finds its own row: already written.
    let existing: Option<String> = tx
        .query_row(
            "SELECT caller FROM usage_requests WHERE request_id=?1",
            [&record.request_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| ())?;
    if let Some(caller) = existing {
        return if caller == record.caller {
            Ok(())
        } else {
            Err(())
        };
    }
    if record
        .attempts
        .iter()
        .any(|attempt| attempt.confirmed_not_dispatched && attempt.dispatched)
    {
        return Err(());
    }
    if tx.is_postgres() {
        let mut statement = tx
            .prepare("SELECT attempt_index FROM sluice_dispatch WHERE request_id=?1")
            .map_err(|_| ())?;
        for index in statement
            .query_map([&record.request_id], |row| row.get::<_, i64>(0))
            .map_err(|_| ())?
        {
            let index = usize::try_from(index.map_err(|_| ())?).map_err(|_| ())?;
            let attempt = record
                .attempts
                .iter_mut()
                .find(|attempt| attempt.index == index)
                .ok_or(())?;
            if !attempt.dispatched && !attempt.confirmed_not_dispatched {
                attempt.dispatched = true;
                record.upstream_cost_micros = None;
            }
        }
    }
    let charge = encode_quote(record.charge.as_ref())?;
    tx.execute("INSERT INTO usage_requests (request_id, caller, alias, protocol, outcome, upstream, account, model, status, started_at, duration_ms, first_byte_ms, prompt_tokens, completion_tokens, total_tokens, cached_input_tokens, currency, charge_json, upstream_cost_micros, cache_write_input_tokens) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)",
        params![record.request_id, record.caller, record.alias, record.protocol, record.outcome, record.upstream, record.account, record.model, record.status, number(record.started_at)?, number(record.duration_ms)?, optional(record.first_byte_ms)?, optional(record.prompt_tokens)?, optional(record.completion_tokens)?, optional(record.total_tokens)?, optional(record.cached_input_tokens)?, record.currency, charge, optional(record.upstream_cost_micros)?, optional(record.cache_write_input_tokens)?]).map_err(|_| ())?;
    for attempt in &record.attempts {
        let index = i64::try_from(attempt.index).map_err(|_| ())?;
        let cost = encode_quote(attempt.cost.as_ref())?;
        tx.execute("INSERT INTO usage_attempts (request_id, attempt_index, upstream, account, model, reason, status, dispatched, cost_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![record.request_id, index, attempt.upstream, attempt.account, attempt.model, attempt.reason, attempt.status, attempt.dispatched, cost]).map_err(|_| ())?;
    }
    budget::finish(&tx, record)?;
    tx.commit().map_err(|_| ())
}

#[cfg(test)]
mod writer_tests {
    use super::*;

    fn sample(request_id: &str, caller: &str) -> UsageRecord {
        UsageRecord {
            request_id: request_id.into(),
            caller: caller.into(),
            alias: "chat".into(),
            protocol: "chat_completions".into(),
            outcome: "success".into(),
            upstream: "up".into(),
            account: "acct".into(),
            model: "m".into(),
            status: 200,
            started_at: 1,
            duration_ms: 2,
            first_byte_ms: None,
            prompt_tokens: Some(3),
            completion_tokens: Some(4),
            total_tokens: Some(7),
            cached_input_tokens: None,
            cache_write_input_tokens: None,
            currency: None,
            charge: None,
            upstream_cost_micros: None,
            attempts: Vec::new(),
        }
    }

    fn rows(conn: &rusqlite::Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM usage_requests", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn rewriting_a_committed_request_is_a_no_op() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        Store::migrate_sqlite(&mut db).unwrap();
        let mut conn = Connection::Sqlite(db);
        assert!(write_record(&mut conn, &mut sample("r1", "alice")).is_ok());
        assert!(write_record(&mut conn, &mut sample("r1", "alice")).is_ok());
        // The same id claimed by another caller is a ledger conflict, not a retry.
        assert!(write_record(&mut conn, &mut sample("r1", "bob")).is_err());
        let Connection::Sqlite(db) = &conn else {
            unreachable!()
        };
        assert_eq!(rows(db), 1);
    }

    #[test]
    fn writer_fails_closed_then_recovers_without_losing_queued_records() {
        let path =
            std::env::temp_dir().join(format!("sluice-writer-{}.sqlite", uuid::Uuid::new_v4()));
        let mut db = rusqlite::Connection::open(&path).unwrap();
        Store::migrate_sqlite(&mut db).unwrap();
        db.busy_timeout(Duration::ZERO).unwrap();
        let blocker = rusqlite::Connection::open(&path).unwrap();
        blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();

        let failed = Arc::new(AtomicBool::new(false));
        let recovery = Arc::new(Mutex::new(None));
        let writer = Writer {
            connection: Arc::new(Mutex::new(Connection::Sqlite(db))),
            failed: Arc::clone(&failed),
            recovery: Arc::clone(&recovery),
            retry: Duration::from_millis(20),
        };
        let (sender, receiver) = mpsc::channel(8);
        let thread = std::thread::spawn(move || writer.run(receiver));

        let (done, first) = oneshot::channel();
        sender
            .blocking_send(Command::Record(Box::new(sample("r1", "alice")), Some(done)))
            .unwrap();
        // The waiting request hears about the first failure right away.
        assert_eq!(first.blocking_recv().unwrap(), Err(()));
        assert!(failed.load(Ordering::Acquire));
        sender
            .blocking_send(Command::Record(Box::new(sample("r2", "alice")), None))
            .unwrap();
        std::thread::sleep(Duration::from_millis(80));
        let state = recovery.lock().unwrap().clone().unwrap();
        assert_eq!(state.request_id, "r1");
        assert!(state.retries >= 1);

        blocker.execute_batch("COMMIT").unwrap();
        let (flushed, wait) = oneshot::channel();
        sender.blocking_send(Command::Flush(flushed)).unwrap();
        wait.blocking_recv().unwrap();
        assert!(!failed.load(Ordering::Acquire));
        assert!(recovery.lock().unwrap().is_none());
        assert_eq!(rows(&blocker), 2);

        drop(sender);
        thread.join().unwrap();
        let _ = std::fs::remove_file(&path);
    }
}
