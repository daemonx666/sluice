use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

const IDLE_TTL: Duration = Duration::from_secs(30 * 60);
const MAX_SESSIONS: usize = 4096;

#[derive(Hash, PartialEq, Eq, Clone)]
pub struct SessionKey {
    caller: String,
    alias: String,
    id: String,
}

impl SessionKey {
    pub fn new(caller: &str, alias: &str, id: &str) -> Self {
        Self {
            caller: caller.into(),
            alias: alias.into(),
            id: id.into(),
        }
    }

    pub fn canary_bucket(&self, identity_key: &str) -> u8 {
        canary_bucket(identity_key, &self.alias, Some(&self.id))
    }
}

pub fn canary_bucket(identity_key: &str, alias: &str, session: Option<&str>) -> u8 {
    let mut hash = Sha256::new();
    hash.update(b"sluice-canary-v1\0");
    for part in [identity_key, alias, session.unwrap_or("")] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let digest = hash.finalize();
    (u64::from_be_bytes(digest[..8].try_into().unwrap()) % 100) as u8
}

#[derive(Clone)]
pub struct Binding {
    pub target: usize,
    pub account: String,
    pub catalog: Option<Arc<crate::gateway::CatalogSnapshot>>,
    seen: Instant,
}

#[derive(Default)]
pub struct Sessions {
    bindings: HashMap<SessionKey, Binding>,
    last_sweep: Option<Instant>,
}

impl Sessions {
    pub(crate) fn sweep(&mut self, now: Instant) {
        self.bindings
            .retain(|_, binding| now.duration_since(binding.seen) < IDLE_TTL);
        self.last_sweep = Some(now);
    }

    pub fn lookup(&mut self, key: &SessionKey, now: Instant) -> Result<Option<Binding>, ()> {
        if let Some(binding) = self.bindings.get(key) {
            if now.duration_since(binding.seen) < IDLE_TTL {
                return Ok(Some(binding.clone()));
            }
            self.bindings.remove(key);
        }
        if self.bindings.len() >= MAX_SESSIONS
            && self
                .last_sweep
                .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(1))
        {
            self.bindings
                .retain(|_, binding| now.duration_since(binding.seen) < IDLE_TTL);
            self.last_sweep = Some(now);
        }
        if self.bindings.len() >= MAX_SESSIONS {
            return Err(());
        }
        Ok(None)
    }

    #[cfg(test)]
    pub fn bind(&mut self, key: &SessionKey, target: usize, account: &str, now: Instant) {
        self.bind_catalog(key, target, account, now, None);
    }

    pub fn bind_catalog(
        &mut self,
        key: &SessionKey,
        target: usize,
        account: &str,
        now: Instant,
        catalog: Option<Arc<crate::gateway::CatalogSnapshot>>,
    ) {
        self.bindings.insert(
            key.clone(),
            Binding {
                target,
                account: account.to_owned(),
                catalog,
                seen: now,
            },
        );
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    #[default]
    Weighted,
    LeastInflight,
    Latency,
}

#[derive(Clone, Copy)]
pub struct Choice {
    pub target: usize,
    pub account: usize,
    pub priority: usize,
    pub weight: u16,
}

// Smooth weighted round robin within the best currently available priority tier.
// Credits are indexed by configured target, never by caller-controlled session IDs.
pub fn weighted(choices: &[Choice], credits: &mut [i64]) -> Choice {
    let priority = choices
        .iter()
        .map(|c| c.priority)
        .min()
        .expect("nonempty candidates");
    let mut best = None::<Choice>;
    let mut total = 0;
    for &choice in choices.iter().filter(|c| c.priority == priority) {
        let weight = i64::from(choice.weight);
        total += weight;
        credits[choice.target] += weight;
        if best.is_none_or(|prev| credits[choice.target] > credits[prev.target]) {
            best = Some(choice);
        }
    }
    let best = best.expect("eligible priority tier");
    credits[best.target] -= total;
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_expires_idle_bindings() {
        let mut sessions = Sessions::default();
        let key = SessionKey::new("team", "chat", "one");
        let now = Instant::now();
        sessions.bind(&key, 0, "account", now);
        sessions.sweep(now + IDLE_TTL);
        assert!(sessions.lookup(&key, now + IDLE_TTL).unwrap().is_none());
    }

    #[test]
    fn bucket_is_stable_and_length_delimited() {
        let bucket = canary_bucket("key", "chat", Some("session"));
        assert_eq!(bucket, canary_bucket("key", "chat", Some("session")));
        assert!(bucket < 100);
        let spread = (0..1000)
            .filter(|i| canary_bucket("key", "chat", Some(&i.to_string())) < 25)
            .count();
        assert!((180..320).contains(&spread));
    }

    #[test]
    fn weights_share_only_the_highest_priority_tier() {
        let choices = [(0, 1), (0, 3), (1, 100)]
            .into_iter()
            .enumerate()
            .map(|(target, (priority, weight))| Choice {
                target,
                account: 0,
                priority,
                weight,
            })
            .collect::<Vec<_>>();
        let mut credits = [0; 3];
        let mut count = [0; 3];
        for _ in 0..20 {
            count[weighted(&choices, &mut credits).target] += 1;
        }
        assert_eq!(count, [5, 15, 0]);
    }

    #[test]
    fn affinity_expires_after_idle_period() {
        let now = Instant::now();
        let key = SessionKey::new("team", "chat", "one");
        let mut sessions = Sessions::default();
        sessions.bind(&key, 2, "account-b", now);
        assert_eq!(sessions.lookup(&key, now).unwrap().unwrap().target, 2);
        assert!(
            sessions
                .lookup(&SessionKey::new("other", "chat", "one"), now)
                .unwrap()
                .is_none()
        );
        assert!(sessions.lookup(&key, now + IDLE_TTL).unwrap().is_none());
    }
}
