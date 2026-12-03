use crate::distributed_traffic::{DesiredRevision, DistributedTraffic};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fmt::Write as _,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const HEARTBEAT: Duration = Duration::from_secs(5);

pub struct Cluster {
    node_id: String,
    instance: String,
    revision: RwLock<String>,
    changed: Notify,
}

#[derive(Serialize)]
pub struct Snapshot {
    pub(crate) nodes: Vec<crate::distributed_traffic::ClusterNode>,
    pub(crate) config_drift: bool,
    desired: DesiredRevision,
    nodes_pending_revision: usize,
}

pub(crate) fn revision(source: &str) -> Result<String, String> {
    let mut config: toml::Value =
        toml::from_str(source).map_err(|_| "invalid node configuration")?;
    let root = config.as_table_mut().ok_or("invalid node configuration")?;
    root.remove("listen");
    for (table, key) in [
        ("distributed_traffic", "node_id"),
        ("usage", "path"),
        ("response_store", "path"),
        ("media_jobs", "path"),
        ("gemini_cache", "path"),
    ] {
        if let Some(section) = root.get_mut(table).and_then(toml::Value::as_table_mut) {
            section.remove(key);
        }
    }
    let canonical = serde_json::to_vec(&config).map_err(|_| "invalid node configuration")?;
    let mut result = String::with_capacity(64);
    for byte in Sha256::digest(canonical) {
        write!(&mut result, "{byte:02x}").expect("format into String");
    }
    Ok(result)
}

impl Cluster {
    pub fn new(node_id: Option<String>, source: &str) -> Result<Self, String> {
        let instance = uuid::Uuid::new_v4().to_string();
        Ok(Self {
            node_id: node_id.unwrap_or_else(|| instance.clone()),
            instance,
            revision: RwLock::new(revision(source)?),
            changed: Notify::new(),
        })
    }

    pub fn applied(&self, source: &str) {
        if let Ok(new_revision) = revision(source) {
            let mut active = self
                .revision
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if *active != new_revision {
                *active = new_revision;
                self.changed.notify_one();
            }
        }
    }

    pub async fn run(
        self: Arc<Self>,
        shared: Arc<DistributedTraffic>,
        shutdown: CancellationToken,
    ) {
        let mut tick = tokio::time::interval(HEARTBEAT);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut previous = None;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tick.tick() => {},
                _ = self.changed.notified() => {},
            }
            let revision = self
                .revision
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            let healthy = shared
                .heartbeat(&self.instance, &self.node_id, &revision)
                .await
                .is_ok();
            if previous != Some(healthy) {
                if healthy {
                    tracing::info!(event="cluster_heartbeat_available", node=%self.node_id);
                } else {
                    tracing::warn!(event="cluster_heartbeat_unavailable", node=%self.node_id);
                }
                previous = Some(healthy);
            }
        }
        let _ = shared.remove_node(&self.instance).await;
    }

    pub async fn snapshot(shared: Option<&DistributedTraffic>) -> Result<Snapshot, ()> {
        let (nodes, desired) = if let Some(shared) = shared {
            tokio::try_join!(shared.nodes(), shared.desired_revision()).map_err(|_| ())?
        } else {
            (Vec::new(), DesiredRevision::default())
        };
        let nodes_pending_revision = desired.revision.as_ref().map_or(0, |revision| {
            nodes
                .iter()
                .filter(|node| &node.revision != revision)
                .count()
        });
        let config_drift = nodes_pending_revision > 0
            || nodes
                .iter()
                .map(|node| &node.revision)
                .collect::<BTreeSet<_>>()
                .len()
                > 1;
        Ok(Snapshot {
            nodes,
            config_drift,
            desired,
            nodes_pending_revision,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_excludes_node_local_values_and_tracks_active_policy() {
        let a = r#"
            listen = "127.0.0.1:8000"
            [distributed_traffic]
            node_id = "a"
            namespace = "cluster"
            [usage]
            path = "a.db"
            [traffic.callers.app]
            max_concurrent = 2
        "#;
        let b = a
            .replace("8000", "8001")
            .replace("\"a\"", "\"b\"")
            .replace("a.db", "b.db");
        assert_eq!(revision(a).unwrap(), revision(&b).unwrap());
        assert_ne!(
            revision(a).unwrap(),
            revision(&b.replace("max_concurrent = 2", "max_concurrent = 3")).unwrap()
        );
    }
}
