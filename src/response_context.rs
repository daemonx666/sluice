use crate::{
    distributed_traffic::{DistributedTraffic, SharedResourceLease},
    response_store::{ResponseStore, StoredResponse},
};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use uuid::Uuid;

#[derive(Default)]
pub struct ResponseLocks(Mutex<HashMap<String, Weak<AsyncMutex<()>>>>);

pub(crate) enum ResourceLease {
    Local { _guard: OwnedMutexGuard<()> },
    Shared(SharedResourceLease),
}

impl ResourceLease {
    pub(crate) fn live(&self) -> bool {
        match self {
            Self::Local { .. } => true,
            Self::Shared(key) => key.live(),
        }
    }

    pub(crate) async fn confirm(&self) -> bool {
        match self {
            Self::Local { .. } => true,
            Self::Shared(key) => key.confirm().await,
        }
    }
}

impl ResponseLocks {
    pub(crate) async fn acquire(
        &self,
        caller: &str,
        id: &str,
        distributed: Option<&DistributedTraffic>,
    ) -> Result<ResourceLease, ()> {
        if let Some(distributed) = distributed {
            return distributed
                .lock_resource(caller, id)
                .await
                .map(ResourceLease::Shared)
                .map_err(|_| ());
        }

        let lock = {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(lock) = state.get(id).and_then(Weak::upgrade) {
                lock
            } else {
                state.retain(|_, lock| lock.strong_count() > 0);
                let lock = Arc::new(AsyncMutex::new(()));
                state.insert(id.into(), Arc::downgrade(&lock));
                lock
            }
        };
        Ok(ResourceLease::Local {
            _guard: lock.lock_owned().await,
        })
    }
}

pub fn valid_public_id(value: &str) -> bool {
    value.strip_prefix("resp_sluice_").is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

pub struct ResponseContext {
    pub previous: Option<StoredResponse>,
    pub store: Option<ResponseStore>,
    created: Option<StoredResponse>,
    target: Option<StoredResponse>,
    pub(crate) lease: Option<ResourceLease>,
}

impl ResponseContext {
    pub fn new(previous: Option<StoredResponse>, store: Option<ResponseStore>) -> Self {
        Self {
            previous,
            store,
            created: None,
            target: None,
            lease: None,
        }
    }

    pub fn prepare_write(
        &mut self,
        caller: &str,
        alias: &str,
        upstream: &str,
        account: &str,
        model: &str,
        base_url: &str,
    ) {
        if self.store.is_some() {
            self.target = Some(StoredResponse {
                public_id: format!("resp_sluice_{}", Uuid::new_v4().simple()),
                upstream_id: String::new(),
                caller: caller.into(),
                alias: alias.into(),
                upstream: upstream.into(),
                account: account.into(),
                model: model.into(),
                base_url: base_url.into(),
            });
        }
    }

    pub fn apply_request(&self, input: &mut Value) {
        if let Some(previous) = &self.previous {
            input["previous_response_id"] = Value::String(previous.upstream_id.clone());
        }
    }

    pub async fn apply_reply(&mut self, value: &mut Value) -> Result<(), ()> {
        if self.lease.as_ref().is_some_and(|lease| !lease.live()) {
            return Err(());
        }

        let response = if value.get("response").is_some_and(Value::is_object) {
            &mut value["response"]
        } else if value.get("object").and_then(Value::as_str) == Some("response")
            || value.get("output").is_some_and(Value::is_array)
        {
            &mut *value
        } else {
            if let Some(created) = &self.created
                && value.get("response_id").and_then(Value::as_str)
                    == Some(created.upstream_id.as_str())
            {
                value["response_id"] = Value::String(created.public_id.clone());
            }
            return Ok(());
        };

        if let Some(parent) = response.get("previous_response_id").and_then(Value::as_str) {
            response["previous_response_id"] = self
                .previous
                .as_ref()
                .filter(|previous| parent == previous.upstream_id)
                .map_or(Value::Null, |previous| {
                    Value::String(previous.public_id.clone())
                });
        }

        if let (Some(store), Some(target)) = (&self.store, &mut self.target)
            && let Some(id) = response.get("id").and_then(Value::as_str)
        {
            if let Some(existing) = &self.created {
                if id != existing.upstream_id {
                    return Err(());
                }
            } else {
                if id.is_empty() || id.len() > 512 || id.chars().any(char::is_control) {
                    return Err(());
                }
                target.upstream_id = id.into();
                store.insert(target.clone()).await.map_err(|_| ())?;
                self.created = Some(target.clone());
            }
            response["id"] = Value::String(target.public_id.clone());
        }
        Ok(())
    }
}
