use crate::config::{Config, Target};
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct Candidate {
    pub upstream: String,
    pub account: String,
    pub model: String,
    pub endpoint: String,
    pub secret: String,
}

#[derive(Clone, Copy)]
pub enum Scope {
    Account,
    Upstream,
}

#[derive(Clone, Copy)]
enum Cooldown {
    Until(Instant),
    Indefinite,
}

impl Cooldown {
    fn active(self, now: Instant) -> bool {
        match self {
            Self::Until(until) => until > now,
            Self::Indefinite => true,
        }
    }

    fn longer(self, other: Self) -> Self {
        match (self, other) {
            (Self::Indefinite, _) | (_, Self::Indefinite) => Self::Indefinite,
            (Self::Until(a), Self::Until(b)) => Self::Until(a.max(b)),
        }
    }
}

struct Account {
    name: String,
    secret: String,
    cooldown: Option<Cooldown>,
}

struct Upstream {
    endpoint: String,
    accounts: Vec<Account>,
    next: usize,
    cooldown: Option<Cooldown>,
}

pub struct Routing {
    upstreams: Mutex<BTreeMap<String, Upstream>>,
}

impl Routing {
    pub fn new(config: &Config) -> Result<Self, String> {
        let mut upstreams = BTreeMap::new();
        for (name, upstream) in &config.upstreams {
            let mut accounts = Vec::with_capacity(upstream.accounts.len());
            for (account, variable) in &upstream.accounts {
                let secret = std::env::var(variable).map_err(|_| {
                    format!("missing credential for upstreams.{name}.accounts.{account}")
                })?;
                if secret.trim().is_empty() {
                    return Err(format!(
                        "missing credential for upstreams.{name}.accounts.{account}"
                    ));
                }
                accounts.push(Account {
                    name: account.clone(),
                    secret,
                    cooldown: None,
                });
            }
            upstreams.insert(
                name.clone(),
                Upstream {
                    endpoint: format!(
                        "{}/chat/completions",
                        upstream.base_url.trim_end_matches('/')
                    ),
                    accounts,
                    next: 0,
                    cooldown: None,
                },
            );
        }
        Ok(Self {
            upstreams: Mutex::new(upstreams),
        })
    }

    pub fn next(&self, targets: &[Target], tried: &HashSet<(String, String)>) -> Option<Candidate> {
        let now = Instant::now();
        let mut upstreams = self.upstreams.lock().unwrap_or_else(|e| e.into_inner());
        for target in targets {
            let Some(upstream) = upstreams.get_mut(&target.upstream) else {
                continue;
            };
            if upstream
                .cooldown
                .is_some_and(|cooldown| cooldown.active(now))
            {
                continue;
            }
            let count = upstream.accounts.len();
            for offset in 0..count {
                let index = (upstream.next + offset) % count;
                let account = &upstream.accounts[index];
                if tried.contains(&(target.upstream.clone(), account.name.clone()))
                    || account
                        .cooldown
                        .is_some_and(|cooldown| cooldown.active(now))
                {
                    continue;
                }
                let candidate = Candidate {
                    upstream: target.upstream.clone(),
                    account: account.name.clone(),
                    model: target.model.clone(),
                    endpoint: upstream.endpoint.clone(),
                    secret: account.secret.clone(),
                };
                upstream.next = (index + 1) % count;
                return Some(candidate);
            }
        }
        None
    }

    pub fn backoff(&self, candidate: &Candidate, scope: Scope, duration: Option<Duration>) {
        let now = Instant::now();
        let cooldown = duration
            .and_then(|d| now.checked_add(d))
            .map_or(Cooldown::Indefinite, Cooldown::Until);
        let mut upstreams = self.upstreams.lock().unwrap_or_else(|e| e.into_inner());
        let Some(upstream) = upstreams.get_mut(&candidate.upstream) else {
            return;
        };
        let slot = match scope {
            Scope::Upstream => &mut upstream.cooldown,
            Scope::Account => {
                let Some(account) = upstream
                    .accounts
                    .iter_mut()
                    .find(|a| a.name == candidate.account)
                else {
                    return;
                };
                &mut account.cooldown
            }
        };
        *slot = Some(slot.map_or(cooldown, |previous| previous.longer(cooldown)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (Routing, Vec<Target>) {
        let config: Config = toml::from_str(
            r#"
listen = "127.0.0.1:3000"
[models]
chat = [{ upstream = "first", model = "m1" }, { upstream = "second", model = "m2" }]
[upstreams.first]
base_url = "https://first.example/v1/"
accounts = { a = "unused", b = "unused" }
[upstreams.second]
base_url = "https://second.example/v1"
accounts = { c = "unused" }
"#,
        )
        .unwrap();
        let upstreams = config
            .upstreams
            .iter()
            .map(|(name, upstream)| {
                (
                    name.clone(),
                    Upstream {
                        endpoint: format!(
                            "{}/chat/completions",
                            upstream.base_url.trim_end_matches('/')
                        ),
                        accounts: upstream
                            .accounts
                            .keys()
                            .map(|name| Account {
                                name: name.clone(),
                                secret: "test-secret".into(),
                                cooldown: None,
                            })
                            .collect(),
                        next: 0,
                        cooldown: None,
                    },
                )
            })
            .collect();
        (
            Routing {
                upstreams: Mutex::new(upstreams),
            },
            config.models.into_values().next().unwrap(),
        )
    }

    #[test]
    fn round_robins_accounts_and_respects_tried() {
        let (routing, targets) = fixture();
        let tried = HashSet::new();
        let a = routing.next(&targets, &tried).unwrap();
        let b = routing.next(&targets, &tried).unwrap();
        assert_eq!((&*a.upstream, &*a.account, &*a.model), ("first", "a", "m1"));
        assert_eq!(b.account, "b");
        assert_eq!(a.endpoint, "https://first.example/v1/chat/completions");
        assert_eq!(routing.next(&targets, &tried).unwrap().account, "a");
        let tried = HashSet::from([("first".into(), "a".into()), ("first".into(), "b".into())]);
        assert_eq!(routing.next(&targets, &tried).unwrap().upstream, "second");
    }

    #[test]
    fn cooldowns_keep_longer_and_fall_through_upstreams() {
        let (routing, targets) = fixture();
        let tried = HashSet::new();
        let a = routing.next(&targets, &tried).unwrap();
        routing.backoff(&a, Scope::Account, None);
        routing.backoff(&a, Scope::Account, Some(Duration::ZERO));
        let b = routing.next(&targets, &tried).unwrap();
        assert_eq!(b.account, "b");
        routing.backoff(&b, Scope::Upstream, Some(Duration::from_secs(60)));
        routing.backoff(&b, Scope::Upstream, Some(Duration::ZERO));
        let c = routing.next(&targets, &tried).unwrap();
        assert_eq!(
            (&*c.upstream, &*c.account, &*c.model),
            ("second", "c", "m2")
        );
        routing.backoff(&c, Scope::Account, Some(Duration::ZERO));
        assert_eq!(routing.next(&targets, &tried).unwrap().account, "c");
        routing.backoff(&c, Scope::Upstream, None);
        assert!(routing.next(&targets, &tried).is_none());
    }
}
