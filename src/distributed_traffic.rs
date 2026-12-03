use crate::traffic::{Limited, Limits, TrafficConfig};
use redis::{Client, Script, aio::ConnectionManager};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fmt::Write as _, sync::Arc, time::Duration};
use tokio::{sync::OnceCell, time::timeout};
use tokio_util::task::TaskTracker;

const OP_TIMEOUT: Duration = Duration::from_secs(2);
const ACQUIRE: &str = r#"
local time = redis.call('TIME')
local now = time[1]*1000 + math.floor(time[2]/1000)
local id, attempt, charged = ARGV[1],ARGV[2],ARGV[3] == '1'
local ttl = 1860000
local upstream_cooling = redis.call('PTTL',KEYS[8])
if upstream_cooling == -1 then return {5,0,0} end
if upstream_cooling >= 0 then return {4,1,0} end
local account_cooling = redis.call('PTTL',KEYS[9])
if account_cooling == -1 then return {5,0,0} end
if account_cooling >= 0 then return {4,2,0} end
for i=1,6,2 do
  redis.call('ZREMRANGEBYSCORE',KEYS[i],'-inf',now-60000)
  redis.call('ZREMRANGEBYSCORE',KEYS[i+1],'-inf',now)
end
for i=1,3 do
  if not charged or i == 3 then
    local rate=tonumber(ARGV[3+i*2-1]); local concurrent=tonumber(ARGV[3+i*2])
    local rkey=KEYS[i*2-1]; local ckey=KEYS[i*2]
    if rate > 0 and redis.call('ZCARD',rkey) >= rate then
      local first=redis.call('ZRANGE',rkey,0,0,'WITHSCORES')
      return {i,1,math.max(1,math.ceil((tonumber(first[2])+60000-now)/1000))}
    end
    if concurrent > 0 and not redis.call('ZSCORE',ckey,id) and redis.call('ZCARD',ckey) >= concurrent then return {i,2,0} end
  end
end
if charged and KEYS[7] ~= KEYS[6] then redis.call('ZREM',KEYS[7],id) end
for i=1,3 do
  if not charged or i == 3 then
    local rate=tonumber(ARGV[3+i*2-1]); local concurrent=tonumber(ARGV[3+i*2])
    if rate > 0 then redis.call('ZADD',KEYS[i*2-1],now,attempt); redis.call('PEXPIRE',KEYS[i*2-1],61000) end
    if concurrent > 0 then redis.call('ZADD',KEYS[i*2],now+ttl,id); redis.call('PEXPIRE',KEYS[i*2],ttl+60000) end
  end
end
return {0,0,0}
"#;
const RELEASE: &str = r#"for i=1,#KEYS do redis.call('ZREM',KEYS[i],ARGV[1]) end return 1"#;
const ROTATION: &str =
    r#"local n=redis.call('INCR',KEYS[1]); redis.call('PEXPIRE',KEYS[1],3600000); return n-1"#;
const COOLDOWN: &str = r#"
local old=redis.call('PTTL',KEYS[1])
if old == -1 then return -1 end
local requested=tonumber(ARGV[1])
if old < requested then redis.call('PSETEX',KEYS[1],requested,'1') end
return 1
"#;

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DistributedConfig {
    pub url_env: String,
    pub namespace: String,
}

impl DistributedConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.url_env.is_empty()
            || self.url_env.contains('=')
            || self.url_env.chars().any(char::is_control)
            || self.namespace.is_empty()
            || self.namespace.len() > 64
            || !self
                .namespace
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || v == b'_' || v == b'-')
        {
            return Err("invalid distributed traffic configuration".into());
        }
        Ok(())
    }
}

pub struct Ticket<'a> {
    pub id: &'a str,
    pub caller: &'a str,
    pub alias: &'a str,
    pub upstream: &'a str,
    pub account: &'a str,
}
#[derive(Debug)]
pub enum SharedError {
    Limited(Limited),
    Cooling { upstream: bool },
    Unavailable,
}

#[derive(Clone)]
pub struct DistributedTraffic {
    client: Client,
    namespace: String,
    manager: Arc<OnceCell<ConnectionManager>>,
    releases: TaskTracker,
}

#[derive(Default)]
pub struct SharedAdmission {
    manager: Option<ConnectionManager>,
    releases: Option<TaskTracker>,
    id: String,
    caller: String,
    alias: String,
    caller_key: String,
    model_key: String,
    account_key: String,
    attempts: u64,
    charged: bool,
}

fn hashed(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let mut result = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut result, "{byte:02x}").expect("format into String");
    }
    result
}
fn limits(value: Option<&Limits>) -> (u32, u32) {
    value.map_or((0, 0), |v| {
        (
            v.requests_per_minute.map_or(0, |v| v.get()),
            v.max_concurrent.map_or(0, |v| v.get()),
        )
    })
}

impl DistributedTraffic {
    pub fn open(config: &DistributedConfig) -> Result<Self, String> {
        config.validate()?;
        let url = std::env::var(&config.url_env)
            .map_err(|_| "missing distributed traffic URL".to_owned())?;
        let client =
            Client::open(url.as_str()).map_err(|_| "invalid distributed traffic URL".to_owned())?;
        Ok(Self {
            client,
            namespace: config.namespace.clone(),
            manager: Arc::new(OnceCell::new()),
            releases: TaskTracker::new(),
        })
    }
    pub async fn check_ready(&self) -> bool {
        let Ok(mut manager) = self.manager().await else {
            return false;
        };
        let result = timeout(
            OP_TIMEOUT,
            redis::cmd("PING").query_async::<String>(&mut manager),
        )
        .await;
        matches!(result, Ok(Ok(ref pong)) if pong == "PONG")
    }
    async fn manager(&self) -> Result<ConnectionManager, SharedError> {
        let result = timeout(
            OP_TIMEOUT,
            self.manager
                .get_or_try_init(|| async { ConnectionManager::new(self.client.clone()).await }),
        )
        .await;
        match result {
            Ok(Ok(manager)) => Ok(manager.clone()),
            _ => Err(SharedError::Unavailable),
        }
    }
    fn key(&self, scope: &str, parts: &[&str], kind: &str) -> String {
        format!(
            "sluice:{{{}}}:{}:{}:{}",
            self.namespace,
            scope,
            hashed(parts),
            kind
        )
    }
    pub async fn rotation_ticket(&self, alias: &str) -> Result<u64, SharedError> {
        if alias.is_empty() || alias.len() > 512 || alias.chars().any(char::is_control) {
            return Err(SharedError::Unavailable);
        }
        let key = self.key("model", &[alias], "rotation");
        let mut manager = self.manager().await?;
        match timeout(
            OP_TIMEOUT,
            Script::new(ROTATION)
                .key(key)
                .invoke_async::<u64>(&mut manager),
        )
        .await
        {
            Ok(Ok(ticket)) => Ok(ticket),
            _ => Err(SharedError::Unavailable),
        }
    }
    pub async fn publish_cooldown(
        &self,
        upstream: &str,
        account: &str,
        scope: crate::routing::Scope,
        duration: Duration,
    ) -> Result<(), SharedError> {
        if [upstream, account]
            .iter()
            .any(|s| s.is_empty() || s.len() > 512 || s.chars().any(char::is_control))
        {
            return Err(SharedError::Unavailable);
        }
        let millis = duration
            .as_millis()
            .checked_add(u128::from(
                !duration.subsec_nanos().is_multiple_of(1_000_000),
            ))
            .ok_or(SharedError::Unavailable)?;
        if millis == 0 || millis > 2_592_000_000 {
            return Err(SharedError::Unavailable);
        }
        let key = match scope {
            crate::routing::Scope::Upstream => self.key("upstream", &[upstream], "cooldown"),
            crate::routing::Scope::Account => self.key("account", &[upstream, account], "cooldown"),
        };
        let mut manager = self.manager().await?;
        match timeout(
            OP_TIMEOUT,
            Script::new(COOLDOWN)
                .key(key)
                .arg(millis as u64)
                .invoke_async::<i64>(&mut manager),
        )
        .await
        {
            Ok(Ok(1)) => Ok(()),
            _ => Err(SharedError::Unavailable),
        }
    }
    pub async fn acquire(
        &self,
        config: &TrafficConfig,
        ticket: Ticket<'_>,
        held: &mut SharedAdmission,
    ) -> Result<(), SharedError> {
        if [
            ticket.id,
            ticket.caller,
            ticket.alias,
            ticket.upstream,
            ticket.account,
        ]
        .iter()
        .any(|v| v.is_empty() || v.len() > 512 || v.chars().any(char::is_control))
        {
            return Err(SharedError::Unavailable);
        }
        if held.charged
            && (held.id != ticket.id || held.caller != ticket.caller || held.alias != ticket.alias)
        {
            return Err(SharedError::Unavailable);
        }
        let mut manager = self.manager().await?;
        let caller_r = self.key("caller", &[ticket.caller], "rate");
        let caller_c = self.key("caller", &[ticket.caller], "concurrency");
        let model_r = self.key("model", &[ticket.alias], "rate");
        let model_c = self.key("model", &[ticket.alias], "concurrency");
        let account_r = self.key("account", &[ticket.upstream, ticket.account], "rate");
        let account_c = self.key("account", &[ticket.upstream, ticket.account], "concurrency");
        let upstream_cooldown = self.key("upstream", &[ticket.upstream], "cooldown");
        let account_cooldown = self.key("account", &[ticket.upstream, ticket.account], "cooldown");
        let old = if held.charged {
            held.account_key.clone()
        } else {
            account_c.clone()
        };
        let number = held
            .attempts
            .checked_add(1)
            .ok_or(SharedError::Unavailable)?;
        let id = hashed(&[ticket.id]);
        let attempt = hashed(&[ticket.id, &number.to_string()]);
        let (cr, cc) = limits(config.callers.get(ticket.caller));
        let (mr, mc) = limits(config.models.get(ticket.alias));
        let (ar, ac) = limits(
            config
                .accounts
                .get(ticket.upstream)
                .and_then(|v| v.get(ticket.account)),
        );
        let script = Script::new(ACQUIRE);
        let mut invoke = script.prepare_invoke();
        for key in [
            &caller_r,
            &caller_c,
            &model_r,
            &model_c,
            &account_r,
            &account_c,
            &old,
            &upstream_cooldown,
            &account_cooldown,
        ] {
            invoke.key(key);
        }
        invoke
            .arg(&id)
            .arg(attempt)
            .arg(if held.charged { 1 } else { 0 })
            .arg(cr)
            .arg(cc)
            .arg(mr)
            .arg(mc)
            .arg(ar)
            .arg(ac);
        let mut pending = PendingRelease {
            manager: manager.clone(),
            tracker: self.releases.clone(),
            id: id.clone(),
            keys: Some(if held.charged {
                vec![account_c.clone()]
            } else {
                vec![caller_c.clone(), model_c.clone(), account_c.clone()]
            }),
        };
        let result = timeout(
            OP_TIMEOUT,
            invoke.invoke_async::<(u8, u8, u64)>(&mut manager),
        )
        .await;
        let (scope, kind, seconds) = match result {
            Ok(Ok(value)) => value,
            _ => return Err(SharedError::Unavailable),
        };
        pending.keys = None;
        if scope == 4 {
            return match kind {
                1 => Err(SharedError::Cooling { upstream: true }),
                2 => Err(SharedError::Cooling { upstream: false }),
                _ => Err(SharedError::Unavailable),
            };
        }
        if scope != 0 {
            let scope = match scope {
                1 => "caller",
                2 => "model",
                3 => "account",
                _ => return Err(SharedError::Unavailable),
            };
            let (kind, retry_after) = match kind {
                1 => ("rate", Some(seconds)),
                2 => ("concurrency", None),
                _ => return Err(SharedError::Unavailable),
            };
            return Err(SharedError::Limited(Limited {
                scope,
                kind,
                retry_after,
            }));
        }
        held.manager = Some(manager);
        held.releases = Some(self.releases.clone());
        held.id = ticket.id.into();
        held.caller = ticket.caller.into();
        held.alias = ticket.alias.into();
        held.caller_key = caller_c;
        held.model_key = model_c;
        held.account_key = account_c;
        held.attempts = number;
        held.charged = true;
        Ok(())
    }
}

impl DistributedTraffic {
    pub async fn flush(&self) {
        self.releases.close();
        self.releases.wait().await;
    }
}

fn release(mut manager: ConnectionManager, tasks: &TaskTracker, keys: Vec<String>, id: String) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tasks.spawn_on(
            async move {
                let script = Script::new(RELEASE);
                let mut invoke = script.prepare_invoke();
                for key in keys {
                    invoke.key(key);
                }
                if !matches!(
                    timeout(OP_TIMEOUT, invoke.arg(id).invoke_async::<i64>(&mut manager)).await,
                    Ok(Ok(_))
                ) {
                    tracing::warn!(event = "distributed_traffic_release_failed");
                }
            },
            &handle,
        );
    }
}

struct PendingRelease {
    manager: ConnectionManager,
    tracker: TaskTracker,
    id: String,
    keys: Option<Vec<String>>,
}
impl Drop for PendingRelease {
    fn drop(&mut self) {
        if let Some(keys) = self.keys.take() {
            release(self.manager.clone(), &self.tracker, keys, self.id.clone());
        }
    }
}

impl Drop for SharedAdmission {
    fn drop(&mut self) {
        if let (Some(manager), Some(tasks)) = (self.manager.take(), self.releases.as_ref()) {
            let keys = vec![
                self.caller_key.clone(),
                self.model_key.clone(),
                self.account_key.clone(),
            ];
            release(manager, tasks, keys, hashed(&[&self.id]));
        }
    }
}
