use crate::local_auth_crypto::Keyring;
use argon2::{
    Algorithm, Argon2, Params, Version,
    password_hash::{PasswordHasher, PasswordVerifier, phc::PasswordHash},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ring::hmac;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use webauthn_rs::prelude::{Webauthn, WebauthnBuilder};

const PHC_PREFIX: &str = "$argon2id$v=19$m=19456,t=2,p=1$";
const HASH_WORKERS: usize = 4;
const ACCOUNT_ATTEMPTS: u32 = 10;
const ADDRESS_ATTEMPTS: u32 = 30;
const TRACKED_KEYS: usize = 100_000;
const ATTEMPT_WINDOW: Duration = Duration::from_secs(60);
const HASH_QUEUE_WAIT: Duration = Duration::from_secs(2);

fn default_account_attempts() -> u32 {
    ACCOUNT_ATTEMPTS
}

fn default_address_attempts() -> u32 {
    ADDRESS_ATTEMPTS
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub origin: String,
    pub rp_id: String,
    pub keyring_env: String,
    pub active_key_id: String,
    #[serde(default)]
    pub development_loopback: bool,
    /// Sign-in attempts per team member from one client address per minute.
    /// Each member also has a ceiling of ten times this across all addresses,
    /// so one address cannot lock a member out. Shared across nodes with Redis.
    #[serde(default = "default_account_attempts")]
    pub account_attempts_per_minute: u32,
    /// Sign-in attempts per trusted client address per minute.
    #[serde(default = "default_address_attempts")]
    pub address_attempts_per_minute: u32,
}

impl Config {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        let origin =
            url::Url::parse(&self.origin).map_err(|_| "invalid local authentication origin")?;
        let loopback = origin.host_str().is_some_and(|host| {
            host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        });
        if origin.origin().ascii_serialization() != self.origin
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
            || !(origin.scheme() == "https"
                || (origin.scheme() == "http" && self.development_loopback && loopback))
            || self.keyring_env.is_empty()
            || self.keyring_env.len() > 255
            || self.keyring_env.contains(['=', '\0'])
            || !has_secret(&self.keyring_env)
            || self.rp_id.is_empty()
            || self.rp_id.len() > 253
            || self.active_key_id.is_empty()
            || self.active_key_id.len() > 64
            || !(1..=1000).contains(&self.account_attempts_per_minute)
            || !(1..=10_000).contains(&self.address_attempts_per_minute)
        {
            return Err("invalid local authentication configuration".into());
        }
        WebauthnBuilder::new(&self.rp_id, &origin)
            .map_err(|_| "invalid local authentication RP ID")?
            .build()
            .map_err(|_| "invalid local authentication WebAuthn configuration")?;
        // When the keyring is visible to this process (preview, apply, startup),
        // reject malformed keys before they can fail a later restart.
        if let Ok(raw) = std::env::var(&self.keyring_env) {
            let keys = parse_keyring(&raw)?;
            Keyring::new(self.active_key_id.clone(), keys)?;
        }
        Ok(())
    }

    pub fn secure(&self) -> bool {
        self.origin.starts_with("https://")
    }
}

/// Password input is rejected separately from a saturated hashing pool so that
/// a busy node reports a retryable outage instead of a credential failure.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HashError {
    Invalid,
    Busy,
}

/// Per-minute limits: one member from one address, one member overall, one address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AttemptLimits {
    pub source: u32,
    pub account: u32,
    pub address: u32,
}

#[derive(Default)]
struct Attempts {
    swept: Option<Instant>,
    counts: HashMap<String, (Instant, u32)>,
}

pub(crate) struct LocalAuth {
    pub config: Config,
    pub keyring: Keyring,
    pub webauthn: Webauthn,
    workers: Arc<Semaphore>,
    dummy_hash: String,
    decoy: hmac::Key,
    attempts: Mutex<Attempts>,
}

fn argon() -> Argon2<'static> {
    Argon2::new(
        Algorithm::Argon2id,
        Version::V0x13,
        Params::new(19_456, 2, 1, Some(32)).expect("fixed Argon2 parameters"),
    )
}

fn parse_keyring(raw: &str) -> Result<BTreeMap<String, [u8; 32]>, String> {
    if raw.len() > 8192 {
        return Err("invalid local authentication keyring".into());
    }
    let encoded: BTreeMap<String, String> =
        serde_json::from_str(raw).map_err(|_| "invalid local authentication keyring")?;
    let mut keys = BTreeMap::new();
    for (id, value) in encoded {
        let bytes = STANDARD
            .decode(value)
            .map_err(|_| "invalid local authentication keyring")?;
        keys.insert(
            id,
            <[u8; 32]>::try_from(bytes).map_err(|_| "invalid local authentication keyring")?,
        );
    }
    Ok(keys)
}

impl LocalAuth {
    pub fn load(config: &Config) -> Result<Self, String> {
        let raw = std::env::var(&config.keyring_env)
            .map_err(|_| "local authentication keyring unavailable")?;
        let keys = parse_keyring(&raw)?;
        let active = *keys
            .get(&config.active_key_id)
            .ok_or("invalid local authentication keyring")?;
        let keyring = Keyring::new(config.active_key_id.clone(), keys)?;
        let origin =
            url::Url::parse(&config.origin).map_err(|_| "invalid local authentication origin")?;
        let webauthn = WebauthnBuilder::new(&config.rp_id, &origin)
            .map_err(|_| "invalid local authentication RP ID")?
            .rp_name("Sluice")
            .build()
            .map_err(|_| "invalid local authentication WebAuthn configuration")?;
        let dummy_hash = argon()
            .hash_password(b"sluice-unknown-identity-dummy")
            .map_err(|_| "password hashing unavailable")?
            .to_string();
        Ok(Self::assemble(
            config.clone(),
            keyring,
            webauthn,
            dummy_hash,
            &active,
        ))
    }

    fn assemble(
        config: Config,
        keyring: Keyring,
        webauthn: Webauthn,
        dummy_hash: String,
        active: &[u8; 32],
    ) -> Self {
        // Decoy credential IDs must be stable across nodes sharing the keyring,
        // otherwise repeated probes could tell an absent passkey from a real one.
        let seed = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, active),
            b"sluice-passkey-decoy-key-v1",
        );
        Self {
            config,
            keyring,
            webauthn,
            workers: Arc::new(Semaphore::new(HASH_WORKERS)),
            dummy_hash,
            decoy: hmac::Key::new(hmac::HMAC_SHA256, seed.as_ref()),
            attempts: Mutex::new(Attempts::default()),
        }
    }

    /// One to three stable decoy credential IDs, mostly one, so members without a
    /// passkey look like members with a typical number of passkeys.
    pub fn decoy_credentials(&self, team: &str, member: &str) -> Vec<Vec<u8>> {
        let mut message = vec![0u8];
        message.extend_from_slice(&(team.len() as u32).to_be_bytes());
        message.extend_from_slice(team.as_bytes());
        message.extend_from_slice(&(member.len() as u32).to_be_bytes());
        message.extend_from_slice(member.as_bytes());
        let count = match hmac::sign(&self.decoy, &message).as_ref()[0] {
            0..=178 => 1,
            179..=229 => 2,
            _ => 3,
        };
        (1..=count)
            .map(|index| {
                message[0] = index;
                hmac::sign(&self.decoy, &message).as_ref().to_vec()
            })
            .collect()
    }

    pub fn attempt_limits(&self) -> AttemptLimits {
        let source = self.config.account_attempts_per_minute;
        AttemptLimits {
            source,
            account: source.saturating_mul(10).min(10_000),
            address: self.config.address_attempts_per_minute,
        }
    }

    pub fn admit_local(&self, team: &str, member: &str, ip: IpAddr) -> Result<bool, ()> {
        let limits = self.attempt_limits();
        let identity = format!("{}:{}:{}:{}", team.len(), team, member.len(), member);
        let keys = [
            (format!("source:{identity}:{ip}"), limits.source),
            (format!("account:{identity}"), limits.account),
            (format!("ip:{ip}"), limits.address),
        ];
        let mut state = self.attempts.lock().map_err(|_| ())?;
        let now = Instant::now();
        // Sweeping is amortised; stale entries are also reset on use below.
        if state
            .swept
            .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(1))
        {
            state
                .counts
                .retain(|_, (started, _)| now.duration_since(*started) < ATTEMPT_WINDOW);
            state.swept = Some(now);
        }
        let live = |entry: Option<&(Instant, u32)>| {
            entry
                .filter(|(started, _)| now.duration_since(*started) < ATTEMPT_WINDOW)
                .map_or(0, |(_, count)| *count)
        };
        if keys
            .iter()
            .any(|(key, limit)| live(state.counts.get(key)) >= *limit)
        {
            return Ok(false);
        }
        let missing = keys
            .iter()
            .filter(|(key, _)| !state.counts.contains_key(key))
            .count();
        if state.counts.len() + missing > TRACKED_KEYS {
            return Err(());
        }
        for (key, _) in keys {
            let entry = state.counts.entry(key).or_insert((now, 0));
            if now.duration_since(entry.0) >= ATTEMPT_WINDOW {
                *entry = (now, 0);
            }
            entry.1 += 1;
        }
        Ok(true)
    }

    /// Waits briefly for a hashing slot so short bursts queue instead of failing.
    async fn hash_permit(&self) -> Option<OwnedSemaphorePermit> {
        tokio::time::timeout(HASH_QUEUE_WAIT, Arc::clone(&self.workers).acquire_owned())
            .await
            .ok()?
            .ok()
    }

    pub async fn hash_password(&self, password: String) -> Result<String, HashError> {
        if !(12..=1024).contains(&password.len()) {
            return Err(HashError::Invalid);
        }
        let permit = self.hash_permit().await.ok_or(HashError::Busy)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            argon()
                .hash_password(password.as_bytes())
                .map(|hash| hash.to_string())
                .map_err(|_| HashError::Busy)
        })
        .await
        .map_err(|_| HashError::Busy)?
    }

    pub async fn verify_password(
        &self,
        password: String,
        stored: Option<String>,
    ) -> Result<bool, ()> {
        if password.len() > 1024 {
            return Err(());
        }
        let known = stored.is_some();
        let hash = stored.unwrap_or_else(|| self.dummy_hash.clone());
        // Do not let corrupt or attacker-controlled PHC parameters allocate unbounded memory.
        if hash.len() > 512 || !hash.starts_with(PHC_PREFIX) {
            return Err(());
        }
        let permit = self.hash_permit().await.ok_or(())?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let parsed = PasswordHash::new(&hash).map_err(|_| ())?;
            let valid = argon()
                .verify_password(password.as_bytes(), &parsed)
                .is_ok();
            Ok(known && valid)
        })
        .await
        .map_err(|_| ())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(origin: &str, rp_id: &str, loopback: bool) -> Config {
        Config {
            origin: origin.into(),
            rp_id: rp_id.into(),
            keyring_env: "LOCAL_KEYS".into(),
            active_key_id: "first".into(),
            development_loopback: loopback,
            account_attempts_per_minute: ACCOUNT_ATTEMPTS,
            address_attempts_per_minute: ADDRESS_ATTEMPTS,
        }
    }

    #[test]
    fn attempt_limits_default_and_are_bounded() {
        let parsed: Config = toml::from_str(
            "origin='https://login.example.com'\nrp_id='example.com'\nkeyring_env='LOCAL_KEYS'\nactive_key_id='first'",
        )
        .unwrap();
        assert_eq!(parsed.account_attempts_per_minute, ACCOUNT_ATTEMPTS);
        assert_eq!(parsed.address_attempts_per_minute, ADDRESS_ATTEMPTS);
        let present = |name: &str| name == "LOCAL_KEYS";
        for (account, address, valid) in [
            (1, 1, true),
            (1000, 10_000, true),
            (0, 30, false),
            (10, 0, false),
            (1001, 30, false),
            (10, 10_001, false),
        ] {
            let mut candidate = parsed.clone();
            candidate.account_attempts_per_minute = account;
            candidate.address_attempts_per_minute = address;
            assert_eq!(
                candidate.validate(&present).is_ok(),
                valid,
                "{account}/{address}"
            );
        }
    }

    fn auth() -> LocalAuth {
        let config = config("http://localhost:8080", "localhost", true);
        let key = [9; 32];
        let keyring =
            Keyring::new("first".into(), BTreeMap::from([("first".into(), key)])).unwrap();
        let origin = url::Url::parse(&config.origin).unwrap();
        let webauthn = WebauthnBuilder::new("localhost", &origin)
            .unwrap()
            .build()
            .unwrap();
        let dummy = argon()
            .hash_password(b"dummy-password-value")
            .unwrap()
            .to_string();
        LocalAuth::assemble(config, keyring, webauthn, dummy, &key)
    }

    #[test]
    fn origin_and_rp_rules_are_strict() {
        let present = |name: &str| name == "LOCAL_KEYS";
        assert!(
            config("https://login.example.com", "example.com", false)
                .validate(&present)
                .is_ok()
        );
        assert!(
            config("http://localhost:8080", "localhost", true)
                .validate(&present)
                .is_ok()
        );
        for bad in [
            // WebAuthn RP IDs are domains; browsers reject IP literal origins.
            config("http://127.0.0.1:8080", "127.0.0.1", true),
            config("http://localhost:8080", "localhost", false),
            config("http://login.example.com", "example.com", true),
            config("https://login.example.com/portal", "example.com", false),
            config("https://user@login.example.com", "example.com", false),
            config("https://login.example.com", "other.example", false),
            config("https://login.example.com", "", false),
        ] {
            assert!(bad.validate(&present).is_err(), "{bad:?}");
        }
        assert!(
            config("https://login.example.com", "example.com", false)
                .validate(&|_| false)
                .is_err()
        );
        let mut no_key = config("https://login.example.com", "example.com", false);
        no_key.active_key_id.clear();
        assert!(no_key.validate(&present).is_err());
    }

    #[test]
    fn https_origins_mark_cookies_secure() {
        let secure = config("https://login.example.com", "example.com", false);
        assert!(secure.secure());
        assert!(!config("http://localhost:8080", "localhost", true).secure());
        let mut out = axum::response::Response::new(axum::body::Body::empty());
        crate::oidc_http::set_cookie(
            &mut out,
            "name",
            "value",
            "/v1/auth/local",
            600,
            secure.secure(),
        );
        let header = out.headers()[axum::http::header::SET_COOKIE]
            .to_str()
            .unwrap();
        for part in [
            "; Secure",
            "; HttpOnly",
            "; SameSite=Lax",
            "Path=/v1/auth/local",
        ] {
            assert!(header.contains(part), "{header}");
        }
    }

    #[test]
    fn keyring_input_is_bounded() {
        let key = STANDARD.encode([1u8; 32]);
        assert_eq!(
            parse_keyring(&format!(r#"{{"a":"{key}"}}"#)).unwrap().len(),
            1
        );
        assert!(parse_keyring(r#"{"a":"c2hvcnQ="}"#).is_err());
        assert!(parse_keyring("not json").is_err());
        assert!(parse_keyring(&" ".repeat(8193)).is_err());
    }

    #[test]
    fn account_and_address_limits_apply_together() {
        let local = auth();
        let ip: IpAddr = "192.0.2.4".parse().unwrap();
        for _ in 0..ACCOUNT_ATTEMPTS {
            assert_eq!(local.admit_local("team", "alice", ip), Ok(true));
        }
        assert_eq!(local.admit_local("team", "alice", ip), Ok(false));
        for index in 0..(ADDRESS_ATTEMPTS - ACCOUNT_ATTEMPTS) {
            assert_eq!(
                local.admit_local("team", &format!("m{index}"), ip),
                Ok(true)
            );
        }
        assert_eq!(local.admit_local("team", "fresh", ip), Ok(false));
        let other: IpAddr = "2001:db8::1".parse().unwrap();
        assert_eq!(local.admit_local("team", "fresh", other), Ok(true));
        // One noisy address cannot lock the member out of every other address.
        assert_eq!(local.admit_local("team", "alice", other), Ok(true));
        let ceiling = local.attempt_limits().account;
        assert_eq!(ceiling, ACCOUNT_ATTEMPTS * 10);
        for index in 0..(ceiling - ACCOUNT_ATTEMPTS - 1) {
            let spread: IpAddr = format!("10.0.{}.{}", index / 250, index % 250 + 1)
                .parse()
                .unwrap();
            assert_eq!(local.admit_local("team", "alice", spread), Ok(true));
        }
        let last: IpAddr = "192.0.2.200".parse().unwrap();
        assert_eq!(local.admit_local("team", "alice", last), Ok(false));
    }

    #[test]
    fn decoys_are_stable_and_identity_bound() {
        let local = auth();
        assert_eq!(
            local.decoy_credentials("a", "b"),
            local.decoy_credentials("a", "b")
        );
        assert_ne!(
            local.decoy_credentials("a", "b"),
            local.decoy_credentials("ab", "")
        );
        let mut counts = [0; 4];
        for index in 0..300 {
            let ids = local.decoy_credentials("team", &format!("m{index}"));
            assert!(ids.iter().all(|id| id.len() == 32));
            counts[ids.len()] += 1;
        }
        assert_eq!(counts[0], 0);
        assert!(
            counts[1] > counts[2] && counts[2] > 0 && counts[3] > 0,
            "{counts:?}"
        );
    }

    #[tokio::test]
    async fn password_bounds_and_stored_parameters_are_enforced() {
        let local = auth();
        assert_eq!(
            local.hash_password("short".into()).await,
            Err(HashError::Invalid)
        );
        assert_eq!(
            local.hash_password("x".repeat(1025)).await,
            Err(HashError::Invalid)
        );
        let stored = local
            .hash_password("correct-horse-battery".into())
            .await
            .unwrap();
        assert!(stored.starts_with(PHC_PREFIX));
        assert_eq!(
            local
                .verify_password("correct-horse-battery".into(), Some(stored.clone()))
                .await,
            Ok(true)
        );
        assert_eq!(
            local
                .verify_password("wrong-horse-battery".into(), Some(stored.clone()))
                .await,
            Ok(false)
        );
        assert_eq!(
            local
                .verify_password("correct-horse-battery".into(), None)
                .await,
            Ok(false)
        );
        let expensive = stored.replacen("m=19456", "m=999999", 1);
        assert_eq!(
            local
                .verify_password("correct-horse-battery".into(), Some(expensive))
                .await,
            Err(())
        );
    }
}
