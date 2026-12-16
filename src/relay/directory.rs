//! Groups and self-service users of the public relay.
//!
//! Each user is a member of the relay's public team and owns one caller ID
//! (`u_…`). Wallets, budgets, usage and traffic all keep working per caller, so
//! code that already reads a caller only needs to ask the directory for that
//! caller's group instead of `sluice.toml`.
//!
//! Every node keeps the whole directory in memory and reloads only the rows
//! whose revision moved since the last poll. Disabling a user also takes effect
//! in the SQL that resolves API keys, so it never waits for a poll.
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;

/// Caller IDs of relay users start with this; `sluice.toml` callers may not.
pub(crate) const CALLER_PREFIX: &str = "u_";
pub(crate) const MAX_GROUPS: usize = 256;
pub(crate) const MAX_GROUP_MODELS: usize = 1024;
/// Every model in the active catalog.
pub(crate) const ALL_MODELS: &str = "*";
pub(crate) const DEFAULT_MULTIPLIER_PPM: u64 = 1_000_000;
const MAX_MULTIPLIER_PPM: u64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Status {
    Active,
    Disabled,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Disabled => "disabled",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "disabled" => Some(Self::Disabled),
            _ => None,
        }
    }
}

/// Site-wide role of a user in the admin console.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SiteRole {
    Admin,
    Root,
}

impl SiteRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Root => "root",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "admin" => Some(Self::Admin),
            "root" => Some(Self::Root),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Group {
    pub id: String,
    pub name: String,
    /// Price multiplier in parts per million; 1_000_000 sells at base price.
    pub price_multiplier_ppm: u64,
    /// Public model aliases, or `["*"]` for the whole catalog.
    pub models: Vec<String>,
    pub requests_per_minute: Option<NonZeroU32>,
    pub max_concurrent: Option<NonZeroU32>,
    /// Spend cap per user per UTC day; `None` leaves only the wallet balance.
    pub daily_limit_micros: Option<u64>,
    pub is_default: bool,
    pub revision: u64,
    pub created_at: u64,
    pub updated_at: u64,
}

impl Group {
    pub fn allows(&self, alias: &str) -> bool {
        self.models
            .iter()
            .any(|model| model == ALL_MODELS || model == alias)
    }

    pub fn traffic_limits(&self) -> Option<crate::traffic::Limits> {
        (self.requests_per_minute.is_some() || self.max_concurrent.is_some()).then_some(
            crate::traffic::Limits {
                requests_per_minute: self.requests_per_minute,
                max_concurrent: self.max_concurrent,
            },
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct User {
    pub team_id: String,
    pub member_id: String,
    pub caller: String,
    pub username: String,
    pub email: Option<String>,
    pub email_verified_at: Option<u64>,
    pub display_name: String,
    pub group_id: String,
    pub site_role: Option<SiteRole>,
    pub status: Status,
    pub inviter_caller: Option<String>,
    pub revision: u64,
    pub created_at: u64,
    pub updated_at: u64,
}

/// Validated fields of a group write; the store stamps revision and times.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GroupInput {
    pub name: String,
    #[serde(default = "default_multiplier")]
    pub price_multiplier_ppm: u64,
    pub models: Vec<String>,
    #[serde(default)]
    pub requests_per_minute: Option<NonZeroU32>,
    #[serde(default)]
    pub max_concurrent: Option<NonZeroU32>,
    #[serde(default)]
    pub daily_limit_micros: Option<u64>,
    #[serde(default)]
    pub is_default: bool,
}

fn default_multiplier() -> u64 {
    DEFAULT_MULTIPLIER_PPM
}

fn plain_text(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.chars().count() <= max
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

pub(crate) fn valid_group_id(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

/// Lowercase ASCII letters, digits, `_`, `.` and `-`; 3 to 32 characters.
pub(crate) fn normalize_username(value: &str) -> Option<String> {
    let lower = value.to_ascii_lowercase();
    ((3..=32).contains(&lower.len())
        && lower.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
        && lower
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric()))
    .then_some(lower)
}

/// A deliberately narrow address check; deliverability is proven by the
/// verification code, not by parsing.
pub(crate) fn normalize_email(value: &str) -> Option<String> {
    let lower = value.trim().to_ascii_lowercase();
    let (local, domain) = lower.rsplit_once('@')?;
    (lower.len() <= 254
        && !local.is_empty()
        && local.len() <= 64
        && !local.contains('@')
        && local.bytes().all(|b| {
            b.is_ascii_graphic()
                && !matches!(
                    b,
                    b'"' | b'(' | b')' | b',' | b':' | b';' | b'<' | b'>' | b'[' | b'\\' | b']'
                )
        })
        && domain.contains('.')
        && !domain.starts_with(['.', '-'])
        && !domain.ends_with(['.', '-'])
        && !domain.contains("..")
        && domain
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-')))
    .then_some(lower)
}

pub(crate) fn valid_display_name(value: &str) -> bool {
    plain_text(value, 64)
}

pub(crate) fn valid_caller(value: &str) -> bool {
    value.strip_prefix(CALLER_PREFIX).is_some_and(|rest| {
        rest.len() == 20
            && rest
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    })
}

/// A fresh caller ID with 100 random bits; the UNIQUE column catches the rest.
pub(crate) fn new_caller() -> Option<String> {
    use ring::rand::{SecureRandom, SystemRandom};
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut bytes = [0u8; 16];
    SystemRandom::new().fill(&mut bytes).ok()?;
    let mut acc = u128::from_be_bytes(bytes);
    let mut out = String::from(CALLER_PREFIX);
    for _ in 0..20 {
        out.push(char::from(ALPHABET[(acc & 31) as usize]));
        acc >>= 5;
    }
    Some(out)
}

impl GroupInput {
    pub fn validate(&mut self) -> Result<(), &'static str> {
        if !plain_text(&self.name, 64) {
            return Err("invalid_group_name");
        }
        if self.price_multiplier_ppm == 0 || self.price_multiplier_ppm > MAX_MULTIPLIER_PPM {
            return Err("invalid_price_multiplier");
        }
        if self.models.is_empty() || self.models.len() > MAX_GROUP_MODELS {
            return Err("invalid_group_models");
        }
        self.models.sort();
        self.models.dedup();
        if self.models.iter().any(|model| !plain_text(model, 256))
            || (self.models.len() > 1 && self.models.iter().any(|model| model == ALL_MODELS))
        {
            return Err("invalid_group_models");
        }
        if self
            .daily_limit_micros
            .is_some_and(|limit| limit == 0 || i64::try_from(limit).is_err())
        {
            return Err("invalid_daily_limit");
        }
        Ok(())
    }
}

/// What a request needs to know about a relay caller.
#[derive(Clone, Debug)]
pub(crate) struct Access {
    pub group: Arc<Group>,
}

/// The in-memory copy of users and groups at one directory revision.
#[derive(Default)]
pub(crate) struct Directory {
    pub revision: u64,
    /// Highest user row revision applied, for the next incremental read.
    pub users_revision: u64,
    pub users_cursor: String,
    groups: HashMap<String, Arc<Group>>,
    users: HashMap<String, Arc<User>>,
}

impl Directory {
    pub fn replace_groups(&mut self, groups: Vec<Group>) {
        self.groups = groups
            .into_iter()
            .map(|group| (group.id.clone(), Arc::new(group)))
            .collect();
    }

    /// Applies a user row unless a newer copy is already present.
    pub fn apply_user(&mut self, user: User) {
        if self
            .users
            .get(&user.caller)
            .is_some_and(|current| current.revision > user.revision)
        {
            return;
        }
        if (user.revision, user.caller.as_str()) > (self.users_revision, self.users_cursor.as_str())
        {
            self.users_revision = user.revision;
            self.users_cursor.clone_from(&user.caller);
        }
        self.users.insert(user.caller.clone(), Arc::new(user));
    }

    pub fn groups(&self) -> impl Iterator<Item = &Arc<Group>> {
        self.groups.values()
    }

    pub fn group(&self, id: &str) -> Option<Arc<Group>> {
        self.groups.get(id).cloned()
    }

    pub fn user(&self, caller: &str) -> Option<Arc<User>> {
        self.users.get(caller).cloned()
    }

    pub fn user_count(&self) -> usize {
        self.users.len()
    }

    /// Access for an active user whose group still exists.
    pub fn access(&self, caller: &str) -> Option<Access> {
        let user = self.users.get(caller)?;
        if user.status != Status::Active {
            return None;
        }
        Some(Access {
            group: self.group(&user.group_id)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(models: &[&str]) -> Group {
        Group {
            id: "g".into(),
            name: "G".into(),
            price_multiplier_ppm: DEFAULT_MULTIPLIER_PPM,
            models: models.iter().map(|m| (*m).to_owned()).collect(),
            requests_per_minute: None,
            max_concurrent: NonZeroU32::new(2),
            daily_limit_micros: None,
            is_default: true,
            revision: 1,
            created_at: 1,
            updated_at: 1,
        }
    }

    fn user(caller: &str, revision: u64, status: Status) -> User {
        User {
            team_id: "public".into(),
            member_id: caller.into(),
            caller: caller.into(),
            username: "alice".into(),
            email: None,
            email_verified_at: None,
            display_name: "Alice".into(),
            group_id: "g".into(),
            site_role: None,
            status,
            inviter_caller: None,
            revision,
            created_at: 1,
            updated_at: 1,
        }
    }

    #[test]
    fn identifiers_are_normalized_and_bounded() {
        let caller = new_caller().unwrap();
        assert!(valid_caller(&caller), "{caller}");
        assert_ne!(Some(caller), new_caller());
        assert!(!valid_caller("u_short"));
        assert!(!valid_caller("team-a"));
        assert_eq!(normalize_username("Alice_1").as_deref(), Some("alice_1"));
        assert_eq!(normalize_username("ab"), None);
        assert_eq!(normalize_username("_alice"), None);
        assert_eq!(normalize_username("al ice"), None);
        assert_eq!(
            normalize_email(" Bob@Example.COM ").as_deref(),
            Some("bob@example.com")
        );
        for bad in [
            "bob",
            "bob@localhost",
            "@x.io",
            "a@b@c.io",
            "a@-x.io",
            "a@x..io",
            "a b@x.io",
        ] {
            assert_eq!(normalize_email(bad), None, "{bad}");
        }
        assert!(valid_group_id("vip-1"));
        assert!(!valid_group_id("VIP"));
    }

    #[test]
    fn group_input_rejects_mixed_wildcards_and_bad_limits() {
        let mut input = GroupInput {
            name: "VIP".into(),
            price_multiplier_ppm: 800_000,
            models: vec!["b".into(), "a".into(), "a".into()],
            requests_per_minute: None,
            max_concurrent: None,
            daily_limit_micros: None,
            is_default: false,
        };
        input.validate().unwrap();
        assert_eq!(input.models, ["a", "b"]);
        input.models = vec!["*".into(), "a".into()];
        assert_eq!(input.validate(), Err("invalid_group_models"));
        input.models = vec!["*".into()];
        input.price_multiplier_ppm = 0;
        assert_eq!(input.validate(), Err("invalid_price_multiplier"));
        input.price_multiplier_ppm = 1;
        input.daily_limit_micros = Some(0);
        assert_eq!(input.validate(), Err("invalid_daily_limit"));
    }

    #[test]
    fn directory_keeps_newest_rows_and_hides_disabled_users() {
        let mut directory = Directory::default();
        directory.replace_groups(vec![group(&["a"])]);
        directory.apply_user(user("u_1", 3, Status::Active));
        directory.apply_user(user("u_1", 2, Status::Disabled));
        let access = directory.access("u_1").unwrap();
        assert!(access.group.allows("a") && !access.group.allows("b"));
        assert_eq!(
            (directory.users_revision, directory.users_cursor.as_str()),
            (3, "u_1")
        );
        directory.apply_user(user("u_1", 4, Status::Disabled));
        assert!(directory.access("u_1").is_none());
        assert!(group(&["*"]).allows("anything"));
        directory.replace_groups(Vec::new());
        directory.apply_user(user("u_2", 5, Status::Active));
        assert!(directory.access("u_2").is_none(), "missing group denies");
    }
}
