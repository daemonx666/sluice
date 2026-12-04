//! Downstream MCP sessions held on this node.
//!
//! A session id is random and only valid for the caller and key that created
//! it, so another user presenting a guessed or leaked id is told the session
//! does not exist. State is node-local: deployments must route a client to the
//! same node for the lifetime of its session.
use super::upstream;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

pub(crate) struct Session {
    pub id: String,
    pub caller: String,
    /// Traffic identity key (digest of a managed key or `caller:<name>`).
    pub key: String,
    pub version: &'static str,
    /// Managed-key digest, kept so revocation can be re-checked later.
    pub digest: Option<crate::auth::IssuedKeyDigest>,
    initialized: AtomicBool,
    last_used: Mutex<Instant>,
    /// Cancelled when the session closes, which also cancels its calls.
    pub closed: CancellationToken,
    inflight: Mutex<HashMap<String, CancellationToken>>,
    /// Upstream sessions by service, private to this downstream session.
    pub upstream: tokio::sync::Mutex<HashMap<String, Arc<upstream::Session>>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BeginError {
    Duplicate,
    Busy,
}

/// Holds one in-flight request registration; dropping it frees the slot.
pub(crate) struct Inflight {
    session: Arc<Session>,
    key: String,
    pub token: CancellationToken,
}

impl Drop for Inflight {
    fn drop(&mut self) {
        self.session
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
        self.session.touch();
    }
}

impl Session {
    pub fn touch(&self) {
        *self.last_used.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
    }

    pub fn initialized(&self) -> bool {
        self.initialized.load(Ordering::Acquire)
    }

    pub fn mark_initialized(&self) {
        self.initialized.store(true, Ordering::Release);
    }

    pub fn busy(&self) -> bool {
        !self
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    fn idle(&self, now: Instant) -> Duration {
        let last = *self.last_used.lock().unwrap_or_else(|e| e.into_inner());
        now.saturating_duration_since(last)
    }

    /// Registers a request id for cancellation. Ids must be unique among the
    /// session's in-flight requests.
    pub fn begin(self: &Arc<Self>, key: String, cap: usize) -> Result<Inflight, BeginError> {
        let mut inflight = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
        if inflight.contains_key(&key) {
            return Err(BeginError::Duplicate);
        }
        if inflight.len() >= cap {
            return Err(BeginError::Busy);
        }
        let token = self.closed.child_token();
        inflight.insert(key.clone(), token.clone());
        Ok(Inflight {
            session: Arc::clone(self),
            key,
            token,
        })
    }

    /// Cancels one of this session's own in-flight requests.
    pub fn cancel(&self, key: &str) -> bool {
        match self
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
        {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CreateError {
    Capacity,
    KeyCapacity,
}

#[derive(Default)]
pub(crate) struct Registry {
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

impl Registry {
    pub fn len(&self) -> usize {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Removes sessions idle longer than `ttl` that have no running calls.
    pub fn sweep(&self, ttl: Duration) -> Vec<Arc<Session>> {
        let now = Instant::now();
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let expired: Vec<String> = sessions
            .iter()
            .filter(|(_, session)| !session.busy() && session.idle(now) > ttl)
            .map(|(id, _)| id.clone())
            .collect();
        expired
            .iter()
            .filter_map(|id| sessions.remove(id))
            .collect()
    }

    pub fn create(
        &self,
        caller: &str,
        key: &str,
        version: &'static str,
        max: usize,
        max_per_key: usize,
        digest: Option<crate::auth::IssuedKeyDigest>,
    ) -> Result<Arc<Session>, CreateError> {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if sessions.len() >= max {
            return Err(CreateError::Capacity);
        }
        if sessions.values().filter(|s| s.key == key).count() >= max_per_key {
            return Err(CreateError::KeyCapacity);
        }
        let session = Arc::new(Session {
            id: format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            ),
            caller: caller.to_owned(),
            key: key.to_owned(),
            version,
            digest,
            initialized: AtomicBool::new(false),
            last_used: Mutex::new(Instant::now()),
            closed: CancellationToken::new(),
            inflight: Mutex::new(HashMap::new()),
            upstream: tokio::sync::Mutex::new(HashMap::new()),
        });
        sessions.insert(session.id.clone(), Arc::clone(&session));
        Ok(session)
    }

    /// Looks a session up for exactly the identity that created it.
    pub fn get(&self, id: &str, caller: &str, key: &str) -> Option<Arc<Session>> {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .filter(|session| session.caller == caller && session.key == key)
            .cloned()?;
        session.touch();
        Some(session)
    }

    pub fn all(&self) -> Vec<Arc<Session>> {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub fn discard(&self, id: &str) -> Option<Arc<Session>> {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
    }

    pub fn remove(&self, id: &str, caller: &str, key: &str) -> Option<Arc<Session>> {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if sessions
            .get(id)
            .is_some_and(|session| session.caller == caller && session.key == key)
        {
            return sessions.remove(id);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sessions_are_private_to_their_identity() {
        let registry = Registry::default();
        let session = registry
            .create("a", "key-a", "2025-11-25", 4, 2, None)
            .unwrap();
        assert!(registry.get(&session.id, "a", "key-a").is_some());
        assert!(registry.get(&session.id, "a", "key-b").is_none());
        assert!(registry.get(&session.id, "b", "key-a").is_none());
        assert!(registry.remove(&session.id, "b", "key-a").is_none());
        assert!(registry.remove(&session.id, "a", "key-a").is_some());
        assert_eq!(registry.len(), 0);
    }

    #[test]
    fn capacity_is_global_and_per_key() {
        let registry = Registry::default();
        registry.create("a", "k1", "v", 3, 2, None).unwrap();
        registry.create("a", "k1", "v", 3, 2, None).unwrap();
        assert_eq!(
            registry.create("a", "k1", "v", 3, 2, None).err().unwrap(),
            CreateError::KeyCapacity
        );
        registry.create("b", "k2", "v", 3, 2, None).unwrap();
        assert_eq!(
            registry.create("c", "k3", "v", 3, 2, None).err().unwrap(),
            CreateError::Capacity
        );
    }

    #[test]
    fn inflight_ids_are_unique_bounded_and_cancel_only_own_requests() {
        let registry = Registry::default();
        let one = registry.create("a", "k1", "v", 4, 4, None).unwrap();
        let two = registry.create("b", "k2", "v", 4, 4, None).unwrap();
        let first = one.begin("1".into(), 2).unwrap();
        assert_eq!(one.begin("1".into(), 2).err(), Some(BeginError::Duplicate));
        let second = one.begin("2".into(), 2).unwrap();
        assert_eq!(one.begin("3".into(), 2).err(), Some(BeginError::Busy));
        assert!(!two.cancel("1"));
        assert!(!first.token.is_cancelled());
        assert!(one.cancel("1"));
        assert!(first.token.is_cancelled() && !second.token.is_cancelled());
        drop(first);
        assert!(one.begin("1".into(), 2).is_ok());
    }

    #[test]
    fn busy_sessions_do_not_expire() {
        let registry = Registry::default();
        let session = registry.create("a", "k", "v", 4, 4, None).unwrap();
        let guard = session.begin("1".into(), 2).unwrap();
        assert!(registry.sweep(Duration::ZERO).is_empty());
        drop(guard);
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(registry.sweep(Duration::ZERO).len(), 1);
    }
}
