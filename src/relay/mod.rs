//! Public relay-station features: operator settings kept in the database and
//! edited from the admin console. Secrets an operator enters are sealed with the
//! relay keyring before they reach storage.
pub(crate) mod access;
pub(crate) mod admin_session;
pub(crate) mod directory;
pub(crate) mod http;
pub(crate) mod settings;
mod setup;
mod users_http;

pub(crate) use directory::SiteRole;

use crate::gateway::Gateway;
use crate::local_auth_crypto::{Keyring, parse_keyring};
use crate::usage_store::{RelayStoreError, SettingWrite, Store};
use directory::{Access, Directory};
use serde::Deserialize;
use std::sync::{Arc, RwLock};
use std::time::Duration;

fn default_public_team() -> String {
    "public".into()
}

fn default_poll_seconds() -> u64 {
    5
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Team that holds self-registered users; created on first use.
    #[serde(default = "default_public_team")]
    pub public_team: String,
    /// JSON object of key ID to base64 32-byte AES-256-GCM keys, shared by all nodes.
    pub keyring_env: String,
    pub active_key_id: String,
    /// How often each node checks the store for settings written elsewhere.
    #[serde(default = "default_poll_seconds")]
    pub settings_poll_seconds: u64,
}

impl Config {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        if !crate::usage_store::valid_identity_id(&self.public_team)
            || self.keyring_env.is_empty()
            || self.keyring_env.len() > 255
            || self.keyring_env.trim() != self.keyring_env
            || self.keyring_env.contains(['=', '\0'])
            || !has_secret(&self.keyring_env)
            || self.active_key_id.is_empty()
            || self.active_key_id.len() > 64
            || !(1..=60).contains(&self.settings_poll_seconds)
        {
            return Err("invalid relay configuration".into());
        }
        // Reject a malformed keyring at preview/apply time, not at the next restart.
        if let Ok(raw) = std::env::var(&self.keyring_env) {
            keyring(self, &raw)?;
        }
        Ok(())
    }
}

fn keyring(config: &Config, raw: &str) -> Result<Keyring, String> {
    let keys = parse_keyring(raw).map_err(|_| "invalid relay keyring")?;
    Ok(Keyring::new(config.active_key_id.clone(), keys).map_err(|_| "invalid relay keyring")?)
}

pub(crate) struct Relay {
    pub config: Config,
    pub keyring: Keyring,
    settings: RwLock<Arc<settings::Snapshot>>,
    directory: RwLock<Directory>,
    setup: setup::SetupToken,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UpdateError {
    Invalid(&'static str),
    Conflict,
    Unavailable,
}

impl Relay {
    pub fn load(config: &Config) -> Result<Self, String> {
        let raw = std::env::var(&config.keyring_env).map_err(|_| "relay keyring unavailable")?;
        Ok(Self {
            config: config.clone(),
            keyring: keyring(config, &raw)?,
            settings: RwLock::new(Arc::new(settings::Snapshot::defaults())),
            directory: RwLock::new(Directory::default()),
            setup: setup::SetupToken::default(),
        })
    }

    fn directory(&self) -> std::sync::RwLockReadGuard<'_, Directory> {
        self.directory.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Group and user of an active relay caller, from this node's copy.
    pub fn access(&self, caller: &str) -> Option<Access> {
        self.directory().access(caller)
    }

    pub fn user(&self, caller: &str) -> Option<Arc<directory::User>> {
        self.directory().user(caller)
    }

    pub fn directory_status(&self) -> (u64, usize) {
        let directory = self.directory();
        (directory.revision, directory.user_count())
    }

    /// Reloads groups when the directory revision moved, then every user row
    /// written since the last reload.
    pub async fn refresh_directory(&self, store: &Store) -> Result<(), String> {
        let unavailable = || "relay directory unavailable".to_owned();
        let (_, revision) = store.relay_revisions().await.map_err(|()| unavailable())?;
        let (loaded, since, cursor) = {
            let directory = self.directory();
            (
                directory.revision == revision && directory.groups().next().is_some(),
                directory.users_revision,
                directory.users_cursor.clone(),
            )
        };
        if loaded {
            return Ok(());
        }
        let (revision, groups) = store.relay_groups().await.map_err(|_| unavailable())?;
        let (mut since, mut cursor) = (since, cursor);
        let mut users = Vec::new();
        loop {
            let page = store
                .relay_users_since(since, cursor.clone(), crate::usage_store::RELAY_PAGE)
                .await
                .map_err(|_| unavailable())?;
            let done = page.len() < crate::usage_store::RELAY_PAGE;
            if let Some(last) = page.last() {
                since = last.revision;
                cursor.clone_from(&last.caller);
            }
            users.extend(page);
            if done {
                break;
            }
        }
        let mut directory = self.directory.write().unwrap_or_else(|e| e.into_inner());
        // Two refreshes may race; never move groups back to an older snapshot.
        if revision >= directory.revision {
            directory.replace_groups(groups);
            directory.revision = revision;
        }
        for user in users {
            directory.apply_user(user);
        }
        Ok(())
    }

    /// Access for a caller that resolved from an API key. A caller created on
    /// another node since the last poll triggers one incremental reload.
    pub async fn ensure_access(&self, store: &Store, caller: &str) -> Option<Access> {
        if let Some(access) = self.access(caller) {
            return Some(access);
        }
        if !directory::valid_caller(caller) {
            return None;
        }
        self.refresh_directory(store).await.ok()?;
        self.access(caller)
    }

    /// Budget policy for a relay caller: the per-request hold comes from the
    /// site settings, the daily cap from the user's group.
    pub fn budget_policy(&self, access: &Access) -> crate::usage_store::BudgetPolicy {
        let hold = u64::try_from(self.settings().integer(settings::RESERVATION_KEY))
            .unwrap_or(1)
            .max(1);
        let daily = access
            .group
            .daily_limit_micros
            .unwrap_or(i64::MAX.unsigned_abs());
        crate::usage_store::BudgetPolicy {
            daily_limit_micros: daily,
            reservation_micros: hold.min(daily),
        }
    }

    pub fn settings(&self) -> Arc<settings::Snapshot> {
        Arc::clone(&self.settings.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Installs a snapshot unless a newer one is already active, so a slow
    /// reload never moves a node back to an older revision.
    fn install(&self, snapshot: settings::Snapshot) {
        let mut current = self.settings.write().unwrap_or_else(|e| e.into_inner());
        if snapshot.revision >= current.revision {
            *current = Arc::new(snapshot);
        }
    }

    /// Reloads settings from the store when its revision moved.
    pub async fn refresh(&self, store: &Store) -> Result<(), String> {
        let (revision, _) = store
            .relay_revisions()
            .await
            .map_err(|_| "relay settings unavailable")?;
        if revision == self.settings().revision {
            return Ok(());
        }
        let (revision, rows) = store
            .site_settings()
            .await
            .map_err(|_| "relay settings unavailable")?;
        let snapshot = settings::Snapshot::from_rows(revision, rows)?;
        // Every stored secret must open with this node's keyring; a node with a
        // missing key would otherwise fail later, on first use.
        for (key, secret) in snapshot.secrets() {
            self.keyring
                .open_bound(settings::SECRET_PURPOSE, key, &secret.sealed)
                .map_err(|_| format!("relay setting {key} cannot be decrypted"))?;
        }
        self.install(snapshot);
        Ok(())
    }

    /// Plain text of a secret setting, opened on demand and never cached.
    #[expect(
        dead_code,
        reason = "read by the registration and sign-in settings of batch 2 (T7)"
    )]
    pub fn secret(&self, key: &str) -> Option<String> {
        let snapshot = self.settings();
        let stored = snapshot.secret(key)?;
        let plain = self
            .keyring
            .open_bound(settings::SECRET_PURPOSE, key, &stored.sealed)
            .ok()?;
        String::from_utf8(plain).ok()
    }

    pub async fn update(
        &self,
        store: &Store,
        input: settings::UpdateInput,
        actor: &str,
    ) -> Result<u64, UpdateError> {
        let expected = input.expected_revision;
        let changes = settings::parse_update(input).map_err(UpdateError::Invalid)?;
        let mut writes = Vec::with_capacity(changes.len());
        for change in changes {
            writes.push(match change {
                settings::Change::Value(key, value) => SettingWrite::Value {
                    key: key.into(),
                    json: value.to_string(),
                },
                settings::Change::Secret(key, plain) => SettingWrite::Secret {
                    key: key.into(),
                    sealed: self
                        .keyring
                        .seal_bound(settings::SECRET_PURPOSE, key, plain.as_bytes())
                        .map_err(|_| UpdateError::Unavailable)?,
                    last4: settings::last4(&plain),
                },
                settings::Change::Clear(key) => SettingWrite::Delete { key: key.into() },
            });
        }
        let revision = self.write(store, expected, writes, actor).await?;
        self.refresh(store)
            .await
            .map_err(|_| UpdateError::Unavailable)?;
        Ok(revision)
    }

    /// Re-encrypts every stored secret setting under the active key.
    pub async fn rotate(&self, store: &Store, actor: &str) -> Result<usize, UpdateError> {
        self.refresh(store)
            .await
            .map_err(|_| UpdateError::Unavailable)?;
        let snapshot = self.settings();
        let mut writes = Vec::new();
        for (key, secret) in snapshot.secrets() {
            if let Some(sealed) = self
                .keyring
                .reseal_bound(settings::SECRET_PURPOSE, key, &secret.sealed)
                .map_err(|_| UpdateError::Unavailable)?
            {
                writes.push(SettingWrite::Secret {
                    key: key.into(),
                    sealed,
                    last4: secret.last4.clone(),
                });
            }
        }
        let count = writes.len();
        if count > 0 {
            self.write(store, snapshot.revision, writes, actor).await?;
            self.refresh(store)
                .await
                .map_err(|_| UpdateError::Unavailable)?;
        }
        Ok(count)
    }

    async fn write(
        &self,
        store: &Store,
        expected: u64,
        writes: Vec<SettingWrite>,
        actor: &str,
    ) -> Result<u64, UpdateError> {
        store
            .update_site_settings(expected, writes, actor.to_owned())
            .await
            .map_err(|error| match error {
                RelayStoreError::Conflict => UpdateError::Conflict,
                RelayStoreError::Invalid => UpdateError::Invalid("invalid_settings_update"),
                RelayStoreError::Unavailable => UpdateError::Unavailable,
            })
    }
}

/// Keeps each node's settings and directory in step with the store.
pub(crate) async fn run(g: Arc<Gateway>) {
    let (Some(relay), Some(store)) = (g.relay.as_ref(), g.usage.as_ref()) else {
        return;
    };
    let period = Duration::from_secs(relay.config.settings_poll_seconds);
    loop {
        tokio::time::sleep(period).await;
        if let Err(error) = relay.refresh(store).await {
            tracing::warn!(event = "relay_settings_refresh_failed", error = %error);
        }
        if let Err(error) = relay.refresh_directory(store).await {
            tracing::warn!(event = "relay_directory_refresh_failed", error = %error);
        }
    }
}
