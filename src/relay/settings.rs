//! Operator settings edited in the admin console instead of `sluice.toml`.
//!
//! Every key is declared once in [`SPECS`] with its type, so the store only ever
//! holds validated, normalized values. Secret keys are sealed with the relay
//! keyring before they are written and are never returned in plain text.
use crate::local_auth_crypto::SealedSecret;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Purpose bound into every sealed setting, with the key as the record ID.
pub(crate) const SECRET_PURPOSE: &str = "site_setting";
const MAX_CHANGES: usize = 64;
const MAX_DOMAINS: usize = 200;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Kind {
    Text { max: usize, multiline: bool },
    Choice(&'static [&'static str]),
    Integer { min: i64, max: i64 },
    Bool,
    Domains,
    Secret { max: usize },
}

pub(crate) struct Spec {
    pub key: &'static str,
    pub kind: Kind,
    /// Shown to anonymous visitors (login page, portal) via `/v1/site`.
    pub public: bool,
    pub default: fn() -> Value,
}

pub(crate) const SPECS: &[Spec] = &[
    Spec {
        key: "site.name",
        kind: Kind::Text {
            max: 64,
            multiline: false,
        },
        public: true,
        default: || json!("Sluice"),
    },
    Spec {
        key: "site.notice",
        kind: Kind::Text {
            max: 4000,
            multiline: true,
        },
        public: true,
        default: || json!(""),
    },
    Spec {
        key: "registration.mode",
        kind: Kind::Choice(&["closed", "invite", "open"]),
        public: true,
        default: || json!("closed"),
    },
    Spec {
        key: "registration.email_verification",
        kind: Kind::Bool,
        public: true,
        default: || json!(true),
    },
    Spec {
        key: "registration.new_user_credit_micros",
        kind: Kind::Integer {
            min: 0,
            max: 1_000_000_000_000,
        },
        public: false,
        default: || json!(0),
    },
    Spec {
        key: "registration.email_domains_allow",
        kind: Kind::Domains,
        public: false,
        default: || json!([]),
    },
    Spec {
        key: "registration.email_domains_deny",
        kind: Kind::Domains,
        public: false,
        default: || json!([]),
    },
    Spec {
        key: "registration.daily_per_ip",
        kind: Kind::Integer {
            min: 1,
            max: 10_000,
        },
        public: false,
        default: || json!(20),
    },
    Spec {
        key: "turnstile.site_key",
        kind: Kind::Text {
            max: 128,
            multiline: false,
        },
        public: true,
        default: || json!(""),
    },
    Spec {
        key: "turnstile.secret_key",
        kind: Kind::Secret { max: 256 },
        public: false,
        default: || Value::Null,
    },
    Spec {
        key: RESERVATION_KEY,
        kind: Kind::Integer {
            min: 1,
            max: 1_000_000_000_000,
        },
        public: false,
        default: || json!(10_000),
    },
];

/// Wallet amount held per request until it settles, in currency micros.
pub(crate) const RESERVATION_KEY: &str = "billing.reservation_micros";

pub(crate) fn spec(key: &str) -> Option<&'static Spec> {
    SPECS.iter().find(|spec| spec.key == key)
}

#[derive(Clone)]
pub(crate) struct StoredSecret {
    pub sealed: SealedSecret,
    pub last4: String,
}

#[derive(Clone)]
struct Meta {
    updated_at: u64,
    updated_by: String,
}

/// One immutable, validated view of every setting at a store revision.
pub(crate) struct Snapshot {
    pub revision: u64,
    values: BTreeMap<&'static str, Value>,
    secrets: BTreeMap<&'static str, StoredSecret>,
    meta: BTreeMap<&'static str, Meta>,
}

/// A stored row as read back from the database.
pub(crate) struct Row {
    pub key: String,
    pub value_json: Option<String>,
    pub secret: Option<StoredSecret>,
    pub updated_at: u64,
    pub updated_by: String,
}

impl Snapshot {
    pub fn defaults() -> Self {
        Self {
            revision: 0,
            values: SPECS
                .iter()
                .filter(|spec| !matches!(spec.kind, Kind::Secret { .. }))
                .map(|spec| (spec.key, (spec.default)()))
                .collect(),
            secrets: BTreeMap::new(),
            meta: BTreeMap::new(),
        }
    }

    /// Rows for keys this binary does not know (written by a newer node) are
    /// skipped; a known key whose stored value no longer validates is an error,
    /// so a node never runs on a silently defaulted setting.
    pub fn from_rows(revision: u64, rows: Vec<Row>) -> Result<Self, String> {
        let mut snapshot = Self::defaults();
        snapshot.revision = revision;
        for row in rows {
            let Some(spec) = spec(&row.key) else {
                continue;
            };
            match (spec.kind, row.value_json, row.secret) {
                (Kind::Secret { .. }, None, Some(secret)) => {
                    snapshot.secrets.insert(spec.key, secret);
                }
                (Kind::Secret { .. }, _, _) => {
                    return Err(format!("invalid stored setting {}", spec.key));
                }
                (kind, Some(raw), None) => {
                    let value: Value = serde_json::from_str(&raw)
                        .map_err(|_| format!("invalid stored setting {}", spec.key))?;
                    let normalized = normalize(kind, &value)
                        .map_err(|_| format!("invalid stored setting {}", spec.key))?;
                    if normalized != value {
                        return Err(format!("invalid stored setting {}", spec.key));
                    }
                    snapshot.values.insert(spec.key, value);
                }
                _ => return Err(format!("invalid stored setting {}", spec.key)),
            }
            snapshot.meta.insert(
                spec.key,
                Meta {
                    updated_at: row.updated_at,
                    updated_by: row.updated_by,
                },
            );
        }
        Ok(snapshot)
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "read by the registration and sign-in settings of batch 2 (T7)"
        )
    )]
    pub fn text(&self, key: &str) -> &str {
        self.values.get(key).and_then(Value::as_str).unwrap_or("")
    }

    pub fn integer(&self, key: &str) -> i64 {
        self.values.get(key).and_then(Value::as_i64).unwrap_or(0)
    }

    #[expect(
        dead_code,
        reason = "read by the registration and sign-in settings of batch 2 (T7)"
    )]
    pub fn flag(&self, key: &str) -> bool {
        self.values
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    #[expect(
        dead_code,
        reason = "read by the registration and sign-in settings of batch 2 (T7)"
    )]
    pub fn domains(&self, key: &str) -> Vec<String> {
        self.values
            .get(key)
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    }

    #[expect(
        dead_code,
        reason = "read by the registration and sign-in settings of batch 2 (T7)"
    )]
    pub fn secret(&self, key: &str) -> Option<&StoredSecret> {
        self.secrets.get(key)
    }

    pub fn secrets(&self) -> impl Iterator<Item = (&'static str, &StoredSecret)> {
        self.secrets.iter().map(|(key, secret)| (*key, secret))
    }

    pub fn admin_view(&self) -> Value {
        let mut settings = Map::new();
        for spec in SPECS {
            let meta = self.meta.get(spec.key);
            let mut entry = json!({
                "kind": kind_name(spec.kind),
                "public": spec.public,
                "updated_at": meta.map(|m| m.updated_at),
                "updated_by": meta.map(|m| m.updated_by.clone()),
            });
            match spec.kind {
                Kind::Secret { .. } => {
                    entry["configured"] = json!(self.secrets.contains_key(spec.key));
                    entry["last4"] = json!(self.secrets.get(spec.key).map(|s| s.last4.clone()));
                }
                Kind::Choice(options) => {
                    entry["options"] = json!(options);
                    entry["value"] = self.values.get(spec.key).cloned().unwrap_or(Value::Null);
                }
                Kind::Integer { min, max } => {
                    entry["min"] = json!(min);
                    entry["max"] = json!(max);
                    entry["value"] = self.values.get(spec.key).cloned().unwrap_or(Value::Null);
                }
                _ => {
                    entry["value"] = self.values.get(spec.key).cloned().unwrap_or(Value::Null);
                }
            }
            settings.insert(spec.key.into(), entry);
        }
        json!({"revision": self.revision, "settings": settings})
    }

    pub fn public_view(&self) -> Value {
        let settings: Map<String, Value> = SPECS
            .iter()
            .filter(|spec| spec.public && !matches!(spec.kind, Kind::Secret { .. }))
            .map(|spec| {
                (
                    spec.key.to_owned(),
                    self.values.get(spec.key).cloned().unwrap_or(Value::Null),
                )
            })
            .collect();
        json!({"revision": self.revision, "settings": settings})
    }
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Text {
            multiline: false, ..
        } => "text",
        Kind::Text {
            multiline: true, ..
        } => "multiline",
        Kind::Choice(_) => "choice",
        Kind::Integer { .. } => "integer",
        Kind::Bool => "bool",
        Kind::Domains => "domains",
        Kind::Secret { .. } => "secret",
    }
}

fn valid_domain(domain: &str) -> bool {
    domain.len() <= 253
        && domain.contains('.')
        && domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

/// Validates a value for its kind and returns the canonical stored form.
pub(crate) fn normalize(kind: Kind, value: &Value) -> Result<Value, ()> {
    match kind {
        Kind::Text { max, multiline } => {
            let text = value.as_str().ok_or(())?;
            let allowed = |c: char| !c.is_control() || (multiline && matches!(c, '\n' | '\t'));
            if text.chars().count() > max || !text.chars().all(allowed) {
                return Err(());
            }
            Ok(json!(text))
        }
        Kind::Choice(options) => {
            let choice = value.as_str().ok_or(())?;
            options.contains(&choice).then(|| json!(choice)).ok_or(())
        }
        Kind::Integer { min, max } => {
            let number = value.as_i64().ok_or(())?;
            (min..=max)
                .contains(&number)
                .then(|| json!(number))
                .ok_or(())
        }
        Kind::Bool => value.as_bool().map(Value::Bool).ok_or(()),
        Kind::Domains => {
            let items = value.as_array().ok_or(())?;
            if items.len() > MAX_DOMAINS {
                return Err(());
            }
            let mut domains = BTreeSet::new();
            for item in items {
                let domain = item.as_str().ok_or(())?.trim().to_ascii_lowercase();
                if !valid_domain(&domain) {
                    return Err(());
                }
                domains.insert(domain);
            }
            Ok(json!(domains))
        }
        Kind::Secret { .. } => Err(()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateInput {
    pub expected_revision: u64,
    #[serde(default)]
    pub values: Map<String, Value>,
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
    #[serde(default)]
    pub clear: Vec<String>,
}

pub(crate) enum Change {
    Value(&'static str, Value),
    Secret(&'static str, String),
    Clear(&'static str),
}

pub(crate) fn parse_update(input: UpdateInput) -> Result<Vec<Change>, &'static str> {
    if input.values.len() + input.secrets.len() + input.clear.len() > MAX_CHANGES {
        return Err("too_many_settings");
    }
    let mut seen = BTreeSet::new();
    let mut changes = Vec::new();
    for (key, value) in &input.values {
        let spec = spec(key).ok_or("unknown_setting")?;
        if matches!(spec.kind, Kind::Secret { .. }) || !seen.insert(spec.key) {
            return Err("invalid_setting");
        }
        changes.push(Change::Value(
            spec.key,
            normalize(spec.kind, value).map_err(|_| "invalid_setting_value")?,
        ));
    }
    for (key, plain) in input.secrets {
        let spec = spec(&key).ok_or("unknown_setting")?;
        let Kind::Secret { max } = spec.kind else {
            return Err("invalid_setting");
        };
        if !seen.insert(spec.key) || plain.is_empty() || plain.len() > max || plain.contains('\0') {
            return Err("invalid_setting_value");
        }
        changes.push(Change::Secret(spec.key, plain));
    }
    for key in &input.clear {
        let spec = spec(key).ok_or("unknown_setting")?;
        if !seen.insert(spec.key) {
            return Err("invalid_setting");
        }
        changes.push(Change::Clear(spec.key));
    }
    if changes.is_empty() {
        return Err("empty_settings_update");
    }
    Ok(changes)
}

/// Last four characters shown in place of a stored secret.
pub(crate) fn last4(plain: &str) -> String {
    let chars: Vec<char> = plain.chars().filter(|c| !c.is_whitespace()).collect();
    if chars.len() < 8 {
        return String::new();
    }
    chars[chars.len() - 4..].iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_spec_default_validates_and_keys_are_unique() {
        let mut keys = BTreeSet::new();
        for spec in SPECS {
            assert!(keys.insert(spec.key), "duplicate {}", spec.key);
            if !matches!(spec.kind, Kind::Secret { .. }) {
                let default = (spec.default)();
                assert_eq!(
                    normalize(spec.kind, &default).unwrap(),
                    default,
                    "{}",
                    spec.key
                );
            }
        }
    }

    #[test]
    fn values_are_validated_and_normalized() {
        let domains = Kind::Domains;
        assert_eq!(
            normalize(domains, &json!(["B.com", " a.com", "b.com"])).unwrap(),
            json!(["a.com", "b.com"])
        );
        assert!(normalize(domains, &json!(["localhost"])).is_err());
        assert!(normalize(domains, &json!(["-a.com"])).is_err());
        assert!(normalize(Kind::Choice(&["a"]), &json!("b")).is_err());
        assert!(normalize(Kind::Integer { min: 1, max: 2 }, &json!(3)).is_err());
        let single = Kind::Text {
            max: 3,
            multiline: false,
        };
        assert!(normalize(single, &json!("a\nb")).is_err());
        assert!(normalize(single, &json!("abcd")).is_err());
        let multi = Kind::Text {
            max: 10,
            multiline: true,
        };
        assert!(normalize(multi, &json!("a\nb")).is_ok());
        assert!(normalize(multi, &json!("a\u{7}")).is_err());
    }

    #[test]
    fn updates_reject_unknown_duplicate_and_misplaced_keys() {
        let parse = |body: Value| parse_update(serde_json::from_value(body).unwrap());
        assert!(parse(json!({"expected_revision":0,"values":{"site.name":"A"}})).is_ok());
        assert_eq!(
            parse(json!({"expected_revision":0,"values":{"nope":1}})).err(),
            Some("unknown_setting")
        );
        assert_eq!(
            parse(json!({"expected_revision":0,"values":{"site.name":"A"},"clear":["site.name"]}))
                .err(),
            Some("invalid_setting")
        );
        assert_eq!(
            parse(json!({"expected_revision":0,"secrets":{"site.name":"x"}})).err(),
            Some("invalid_setting")
        );
        assert_eq!(
            parse(json!({"expected_revision":0})).err(),
            Some("empty_settings_update")
        );
        assert!(
            serde_json::from_value::<UpdateInput>(json!({"expected_revision":0,"extra":1}))
                .is_err()
        );
    }

    #[test]
    fn stored_rows_round_trip_and_unknown_keys_are_skipped() {
        let rows = vec![
            Row {
                key: "site.name".into(),
                value_json: Some("\"Relay\"".into()),
                secret: None,
                updated_at: 5,
                updated_by: "op".into(),
            },
            Row {
                key: "future.key".into(),
                value_json: Some("1".into()),
                secret: None,
                updated_at: 5,
                updated_by: "op".into(),
            },
        ];
        let snapshot = Snapshot::from_rows(3, rows).unwrap();
        assert_eq!(snapshot.text("site.name"), "Relay");
        assert_eq!(snapshot.text("registration.mode"), "closed");
        assert_eq!(
            snapshot.admin_view()["settings"]["site.name"]["updated_by"],
            "op"
        );
        assert!(
            snapshot.public_view()["settings"]
                .get("registration.daily_per_ip")
                .is_none()
        );
        let bad = vec![Row {
            key: "registration.mode".into(),
            value_json: Some("\"sometimes\"".into()),
            secret: None,
            updated_at: 1,
            updated_by: "op".into(),
        }];
        assert!(Snapshot::from_rows(1, bad).is_err());
    }

    #[test]
    fn last4_hides_short_secrets() {
        assert_eq!(last4("sk-abcdefgh1234"), "1234");
        assert_eq!(last4("short"), "");
    }
}
