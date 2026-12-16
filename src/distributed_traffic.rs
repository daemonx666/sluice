mod desired_config;
pub(crate) use desired_config::{DesiredRevision, MAX_GENERATION, RevisionConflict};
mod request;
pub(crate) use request::SharedRequest;

use crate::traffic::{Limited, Limits, TrafficConfig};
use redis::{Client, Script, aio::ConnectionManager};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{sync::OnceCell, time::timeout};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

const OP_TIMEOUT: Duration = Duration::from_secs(2);
const RESOURCE_LEASE_MILLIS: u64 = 25_000;
const RESOURCE_RENEWAL: Duration = Duration::from_secs(5);
const RESOURCE_OWNED: &str = r#"
    if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('PTTL', KEYS[1]) <= 0 then return 0 end
    if tonumber(ARGV[2]) > 0 then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
    return 1
"#;
const RESOURCE_RELEASE: &str = r#"
    if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
    return redis.call('DEL', KEYS[1])
"#;

const ACQUIRE: &str = r#"
local time = redis.call('TIME')
local now = time[1]*1000 + math.floor(time[2]/1000)
local id, attempt, charged = ARGV[1],ARGV[2],ARGV[3] == '1'
local ttl = 1860000
local upstream_cooling = redis.call('PTTL',KEYS[8])
if upstream_cooling == -1 then return {5,0,0} end
if upstream_cooling >= 0 then return {4,1,math.max(1,upstream_cooling)} end
local account_cooling = redis.call('PTTL',KEYS[9])
if account_cooling == -1 then return {5,0,0} end
if account_cooling >= 0 then return {4,2,math.max(1,account_cooling)} end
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
local count=tonumber(ARGV[10])
local hits={}
for i=1,count do
  local k=10+(i-1)*4
  local a=11+(i-1)*9
  local rate,concurrent=tonumber(ARGV[a]),tonumber(ARGV[a+1])
  local shadow,per_attempt=ARGV[a+2]=='1',ARGV[a+3]=='1'
  redis.call('ZREMRANGEBYSCORE',KEYS[k],'-inf',now-60000)
  redis.call('ZREMRANGEBYSCORE',KEYS[k+1],'-inf',now)
  do
    local kind,seconds=0,0
    if (not charged or per_attempt) and rate>0 and redis.call('ZCARD',KEYS[k])>=rate then
      local first=redis.call('ZRANGE',KEYS[k],0,0,'WITHSCORES')
      kind=1; seconds=math.max(1,math.ceil((tonumber(first[2])+60000-now)/1000))
    elseif (not charged or per_attempt) and concurrent>0 and not redis.call('ZSCORE',KEYS[k+1],id) and redis.call('ZCARD',KEYS[k+1])>=concurrent then kind=2 end
    if kind==0 and tonumber(ARGV[a+4])>0 then
      local expired=redis.call('ZRANGEBYSCORE',KEYS[k+2],'-inf',now)
      for _,token in ipairs(expired) do redis.call('HDEL',KEYS[k+3],token) end
      redis.call('ZREMRANGEBYSCORE',KEYS[k+2],'-inf',now)
      local input,output=tonumber(ARGV[a+4]),tonumber(ARGV[a+5])
      local entries=redis.call('ZRANGE',KEYS[k+2],0,-1)
      if #entries>=65536 then return {5,0,0} end
      for _,token in ipairs(entries) do
        local value=redis.call('HGET',KEYS[k+3],token)
        if not value then return {5,0,0} end
        local x,y=string.match(value,'^(%d+),(%d+)$')
        if not x then return {5,0,0} end
        input=input+tonumber(x); output=output+tonumber(y)
      end
      local mi,mo,mt=tonumber(ARGV[a+6]),tonumber(ARGV[a+7]),tonumber(ARGV[a+8])
      if (mi>0 and input>mi) or (mo>0 and output>mo) or (mt>0 and input+output>mt) then kind=3; seconds=60 end
    end
    if kind>0 then
      if not shadow then return {6+i,kind,seconds} end
      table.insert(hits,i); table.insert(hits,kind); table.insert(hits,seconds)
    end
  end
end
local ir,ic,registry=KEYS[#KEYS-2],KEYS[#KEYS-1],KEYS[#KEYS]
local ia=11+count*9
local iprate,ipconcurrent=tonumber(ARGV[ia]),tonumber(ARGV[ia+1])
local ipmember=ARGV[ia+2]
if not charged and (iprate>0 or ipconcurrent>0) then
  redis.call('ZREMRANGEBYSCORE',registry,'-inf',now)
  if not redis.call('ZSCORE',registry,ipmember) and redis.call('ZCARD',registry)>=65536 then return {6,4,0} end
  redis.call('ZREMRANGEBYSCORE',ir,'-inf',now-60000)
  redis.call('ZREMRANGEBYSCORE',ic,'-inf',now)
  if iprate>0 and redis.call('ZCARD',ir)>=iprate then
    local first=redis.call('ZRANGE',ir,0,0,'WITHSCORES')
    return {6,1,math.max(1,math.ceil((tonumber(first[2])+60000-now)/1000))}
  end
  if ipconcurrent>0 and redis.call('ZCARD',ic)>=ipconcurrent then return {6,2,0} end
end
if charged and KEYS[7] ~= KEYS[6] then redis.call('ZREM',KEYS[7],id) end
for k=10+count*4,#KEYS-3 do
  local keep=false
  for i=1,count do if KEYS[k]==KEYS[11+(i-1)*4] then keep=true end end
  if not keep then redis.call('ZREM',KEYS[k],id) end
end
for i=1,3 do
  if not charged or i == 3 then
    local rate=tonumber(ARGV[3+i*2-1]); local concurrent=tonumber(ARGV[3+i*2])
    if rate > 0 then redis.call('ZADD',KEYS[i*2-1],now,attempt); redis.call('PEXPIRE',KEYS[i*2-1],61000) end
    if concurrent > 0 then redis.call('ZADD',KEYS[i*2],now+ttl,id); redis.call('PEXPIRE',KEYS[i*2],ttl+60000) end
  end
end
for i=1,count do
  local k=10+(i-1)*4
  local a=11+(i-1)*9
  local rate,concurrent=tonumber(ARGV[a]),tonumber(ARGV[a+1])
  if not charged or ARGV[a+3]=='1' then
    if rate>0 then
      redis.call('ZADD',KEYS[k],now,attempt)
      local excess=redis.call('ZCARD',KEYS[k])-rate
      if excess>0 then redis.call('ZREMRANGEBYRANK',KEYS[k],0,excess-1) end
      redis.call('PEXPIRE',KEYS[k],61000)
    end
    if concurrent>0 then redis.call('ZADD',KEYS[k+1],now+ttl,id); redis.call('PEXPIRE',KEYS[k+1],ttl+60000) end
  end
  if tonumber(ARGV[a+4])>0 then
    redis.call('HSET',KEYS[k+3],attempt,ARGV[a+4]..','..ARGV[a+5])
    redis.call('ZADD',KEYS[k+2],now+ttl,attempt)
    redis.call('PEXPIRE',KEYS[k+2],ttl+60000); redis.call('PEXPIRE',KEYS[k+3],ttl+60000)
  end
end
if not charged and (iprate>0 or ipconcurrent>0) then
  redis.call('ZADD',registry,now+ttl+60000,ipmember); redis.call('PEXPIRE',registry,ttl+60000)
  if iprate>0 then redis.call('ZADD',ir,now,attempt); redis.call('PEXPIRE',ir,61000) end
  if ipconcurrent>0 then redis.call('ZADD',ic,now+ttl,id); redis.call('PEXPIRE',ic,ttl+60000) end
end
local result={0,0,0}
for _,v in ipairs(hits) do table.insert(result,v) end
return result
"#;
const RELEASE: &str = r#"for i=1,#KEYS do redis.call('ZREM',KEYS[i],ARGV[1]) end return 1"#;
const SETTLE_TOKENS: &str = r#"
if not redis.call('ZSCORE',KEYS[1],ARGV[1]) then return 0 end
local t=redis.call('TIME'); local now=t[1]*1000+math.floor(t[2]/1000)
if ARGV[2]~='' then redis.call('HSET',KEYS[2],ARGV[1],ARGV[2]) end
redis.call('ZADD',KEYS[1],now+60000,ARGV[1])
return 1
"#;
const ROTATION: &str =
    r#"local n=redis.call('INCR',KEYS[1]); redis.call('PEXPIRE',KEYS[1],3600000); return n-1"#;
const COOLDOWN: &str = r#"
local old=redis.call('PTTL',KEYS[1])
if old == -1 then return -1 end
local requested=tonumber(ARGV[1])
redis.call('INCR',KEYS[2])
if old < requested then redis.call('PSETEX',KEYS[1],requested,'1') end
return 1
"#;
// Epoch keys deliberately have no TTL: resetting an epoch could make a stale lease or sample valid again.
const POLL_PROBE: &str = r#"
local upstream_cool=redis.call('PTTL',KEYS[5])
local account_cool=redis.call('PTTL',KEYS[6])
if upstream_cool == -1 or account_cool == -1 then return redis.error_reply('invalid cooldown') end
if upstream_cool >= 0 or account_cool >= 0 then return {0,'',''} end
local ue=redis.call('GET',KEYS[3]) or '0'
local ae=redis.call('GET',KEYS[4]) or '0'
if redis.call('EXISTS',KEYS[2]) == 1 then
  if redis.call('PTTL',KEYS[2]) == -1 then return redis.error_reply('invalid sample expiry') end
  local v=redis.call('HMGET',KEYS[2],'token','result','ue','ae')
  if not v[1] or not v[2] or not v[3] or not v[4] then return redis.error_reply('invalid probe sample') end
  if string.len(v[2]) > 1048576 then return redis.error_reply('probe sample too large') end
  if v[3] == ue and v[4] == ae then return {2,v[1],v[2]} end
end
if redis.call('EXISTS',KEYS[1]) == 1 then
  if redis.call('PTTL',KEYS[1]) == -1 then return redis.error_reply('invalid lease expiry') end
  return {0,'',''}
end
redis.call('HSET',KEYS[1],'token',ARGV[1],'ue',ue,'ae',ae)
redis.call('PEXPIRE',KEYS[1],12000)
return {1,ARGV[1],''}
"#;
const COMPLETE_PROBE: &str = r#"
local lease=redis.call('HMGET',KEYS[1],'token','ue','ae')
if not lease[1] or lease[1] ~= ARGV[1] then return 0 end
local ue=redis.call('GET',KEYS[3]) or '0'
local ae=redis.call('GET',KEYS[4]) or '0'
local upstream_cool=redis.call('PTTL',KEYS[5])
local account_cool=redis.call('PTTL',KEYS[6])
if upstream_cool == -1 or account_cool == -1 then return redis.error_reply('invalid cooldown') end
if not lease[2] or not lease[3] or lease[2] ~= ue or lease[3] ~= ae or upstream_cool >= 0 or account_cool >= 0 then
  redis.call('DEL',KEYS[1]); return 0
end
redis.call('HSET',KEYS[2],'token',ARGV[1],'result',ARGV[2],'ue',ue,'ae',ae)
redis.call('PEXPIRE',KEYS[2],ARGV[3]); redis.call('DEL',KEYS[1]); return 1
"#;
const INVALIDATE_PROBE: &str = r#"redis.call('INCR',KEYS[1]); return 1"#;
const HEARTBEAT: &str = r#"
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local stale=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now-30000,'LIMIT',0,256)
for _,id in ipairs(stale) do redis.call('ZREM',KEYS[1],id); redis.call('HDEL',KEYS[2],id) end
redis.call('ZADD',KEYS[1],now,ARGV[1]); redis.call('HSET',KEYS[2],ARGV[1],ARGV[2])
redis.call('PEXPIRE',KEYS[1],60000); redis.call('PEXPIRE',KEYS[2],60000)
return 1
"#;
const NODES: &str = r#"
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local stale=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now-30000,'LIMIT',0,256)
for _,id in ipairs(stale) do redis.call('ZREM',KEYS[1],id); redis.call('HDEL',KEYS[2],id) end
local entries=redis.call('ZRANGEBYSCORE',KEYS[1],'(' .. string.format('%.0f',now-30000),'+inf','WITHSCORES','LIMIT',0,256)
local result={}
for i=1,#entries,2 do
  local metadata=redis.call('HGET',KEYS[2],entries[i])
  if not metadata then return redis.error_reply('missing node metadata') end
  table.insert(result,metadata); table.insert(result,entries[i+1])
end
return result
"#;
const REMOVE_NODE: &str =
    r#"redis.call('ZREM',KEYS[1],ARGV[1]); redis.call('HDEL',KEYS[2],ARGV[1]); return 1"#;

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DistributedConfig {
    pub url_env: String,
    pub namespace: String,
    #[serde(default)]
    pub node_id: Option<String>,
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
            || self.node_id.as_ref().is_some_and(|s| !valid_node_id(s))
        {
            return Err("invalid distributed traffic configuration".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ClusterNode {
    pub node_id: String,
    pub instance: String,
    pub revision: String,
    pub last_seen_unix_ms: u64,
}

#[derive(Serialize, Deserialize)]
struct NodeMetadata {
    node_id: String,
    instance: String,
    revision: String,
}

fn valid_node_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}
fn valid_instance(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|uuid| uuid.to_string() == value)
}
pub(crate) fn valid_revision(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub struct Ticket<'a> {
    pub identity: &'a crate::traffic::Identity,
    pub id: &'a str,
    pub caller: &'a str,
    pub alias: &'a str,
    pub upstream: &'a str,
    pub account: &'a str,
}
#[derive(Debug)]
pub enum SharedError {
    Limited(Limited),
    Cooling { upstream: bool, remaining_ms: u64 },
    Unavailable,
}

pub struct ProbeKey<'a> {
    pub upstream: &'a str,
    pub account: &'a str,
    pub generation: &'a str,
}
#[derive(Debug)]
pub enum ProbeAction {
    Run(String),
    Sample { token: String, result: String },
    Wait,
}

#[derive(Clone)]
pub struct DistributedTraffic {
    client: Client,
    namespace: String,
    manager: Arc<OnceCell<ConnectionManager>>,
    releases: TaskTracker,
}

pub(crate) struct SharedResourceLease {
    manager: ConnectionManager,
    tasks: TaskTracker,
    key: String,
    token: String,
    live: Arc<AtomicBool>,
    stop: CancellationToken,
}

impl SharedResourceLease {
    pub(crate) fn live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    pub(crate) async fn confirm(&self) -> bool {
        if !self.live() {
            return false;
        }
        let result = resource_owned(&mut self.manager.clone(), &self.key, &self.token, 0).await;
        if !result {
            self.live.store(false, Ordering::Release);
        }
        result
    }

    fn maintain(&self) {
        let mut manager = self.manager.clone();
        let key = self.key.clone();
        let token = self.token.clone();
        let live = Arc::clone(&self.live);
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(RESOURCE_RENEWAL) => {}
                }
                if !resource_owned(&mut manager, &key, &token, RESOURCE_LEASE_MILLIS).await {
                    live.store(false, Ordering::Release);
                    return;
                }
            }
        });
    }
}

async fn resource_owned(
    manager: &mut ConnectionManager,
    key: &str,
    token: &str,
    renew_ms: u64,
) -> bool {
    let script = Script::new(RESOURCE_OWNED);
    matches!(
        timeout(
            OP_TIMEOUT,
            script
                .key(key)
                .arg(token)
                .arg(renew_ms)
                .invoke_async::<i64>(manager)
        )
        .await,
        Ok(Ok(1)),
    )
}

impl Drop for SharedResourceLease {
    fn drop(&mut self) {
        self.stop.cancel();
        let mut manager = self.manager.clone();
        let key = self.key.clone();
        let token = self.token.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.tasks.spawn_on(
                async move {
                    let script = Script::new(RESOURCE_RELEASE);
                    if timeout(
                        OP_TIMEOUT,
                        script.key(key).arg(token).invoke_async::<i64>(&mut manager),
                    )
                    .await
                    .is_err()
                    {
                        tracing::warn!(event = "shared_resource_release_timeout");
                    }
                },
                &handle,
            );
        }
    }
}

#[derive(Default)]
pub struct SharedAdmission {
    token_receipts: Vec<TokenReceipt>,
    extra_keys: Vec<String>,
    manager: Option<ConnectionManager>,
    releases: Option<TaskTracker>,
    id: String,
    caller: String,
    alias: String,
    caller_key: String,
    model_key: String,
    ip_key: String,
    account_key: String,
    attempts: u64,
    charged: bool,
}

struct TokenReceipt {
    manager: ConnectionManager,
    tasks: TaskTracker,
    keys: (String, String),
    id: String,
    actual: String,
}

impl SharedAdmission {
    pub fn settle_tokens(&mut self, input: Option<u64>, output: Option<u64>) {
        if let (Some(input), Some(output)) = (input, output) {
            for receipt in &mut self.token_receipts {
                receipt.actual = format!("{input},{output}");
            }
        }
    }
}

impl Drop for TokenReceipt {
    fn drop(&mut self) {
        let mut manager = self.manager.clone();
        let keys = self.keys.clone();
        let id = self.id.clone();
        let actual = self.actual.clone();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(event = "traffic_token_settlement_failed");
            return;
        };
        self.tasks.spawn_on(
            async move {
                let script = Script::new(SETTLE_TOKENS);
                if !matches!(
                    timeout(
                        OP_TIMEOUT,
                        script
                            .key(keys.0)
                            .key(keys.1)
                            .arg(id)
                            .arg(actual)
                            .invoke_async::<i64>(&mut manager)
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    tracing::warn!(event = "traffic_token_settlement_failed");
                }
            },
            &handle,
        );
    }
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
fn ttl_millis(duration: Duration) -> Result<u64, SharedError> {
    let millis = duration.as_nanos().div_ceil(1_000_000);
    if !(1..=2_592_000_000).contains(&millis) {
        return Err(SharedError::Unavailable);
    }
    Ok(millis as u64)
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
    /// Counts one sign-in attempt for a member from one address, the member
    /// overall and the address; any exhausted window rejects without counting.
    pub(crate) async fn admit_local_auth(
        &self,
        team: &str,
        member: &str,
        ip: std::net::IpAddr,
        limits: crate::local_auth::AttemptLimits,
    ) -> Result<bool, ()> {
        const SCRIPT: &str = r#"
local t = redis.call('TIME')
local now = tonumber(t[1])
redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', now)
local missing = 0
for i=1,3 do if redis.call('EXISTS', KEYS[i]) == 0 then missing = missing + 1 end end
if redis.call('ZCARD', KEYS[4]) + missing > 100000 then return -1 end
for i=1,3 do
  if tonumber(redis.call('GET', KEYS[i]) or '0') >= tonumber(ARGV[i]) then return 0 end
end
for i=1,3 do
  local n = redis.call('INCR', KEYS[i])
  if n == 1 then redis.call('EXPIRE', KEYS[i], 60) end
  local ttl = redis.call('TTL', KEYS[i])
  if ttl < 0 then return -1 end
  redis.call('ZADD', KEYS[4], now + ttl, KEYS[i])
end
redis.call('EXPIRE', KEYS[4], 120)
return 1
"#;
        let address = ip.to_string();
        let source = self.key("local_auth_source", &[team, member, &address], "attempts");
        let account = self.key("local_auth_account", &[team, member], "attempts");
        let address = self.key("local_auth_ip", &[&address], "attempts");
        let registry = self.key("local_auth", &["registry"], "attempts");
        let mut manager = self.manager().await.map_err(|_| ())?;
        let script = Script::new(SCRIPT);
        let mut invocation = script.key(source);
        invocation
            .key(account)
            .key(address)
            .key(registry)
            .arg(limits.source)
            .arg(limits.account)
            .arg(limits.address);
        let value = timeout(OP_TIMEOUT, invocation.invoke_async::<i64>(&mut manager))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        match value {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(()),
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
    fn node_keys(&self) -> (String, String) {
        (
            self.key("cluster", &["nodes"], "heartbeat"),
            self.key("cluster", &["nodes"], "metadata"),
        )
    }
    pub async fn heartbeat(
        &self,
        instance: &str,
        node_id: &str,
        revision: &str,
    ) -> Result<(), SharedError> {
        if !valid_instance(instance) || !valid_node_id(node_id) || !valid_revision(revision) {
            return Err(SharedError::Unavailable);
        }
        let metadata = serde_json::to_string(&NodeMetadata {
            node_id: node_id.into(),
            instance: instance.into(),
            revision: revision.into(),
        })
        .map_err(|_| SharedError::Unavailable)?;
        let (index, data) = self.node_keys();
        let mut manager = self.manager().await?;
        let result = timeout(
            OP_TIMEOUT,
            Script::new(HEARTBEAT)
                .key(index)
                .key(data)
                .arg(instance)
                .arg(metadata)
                .invoke_async::<i64>(&mut manager),
        )
        .await;
        if matches!(result, Ok(Ok(1))) {
            Ok(())
        } else {
            Err(SharedError::Unavailable)
        }
    }
    pub async fn nodes(&self) -> Result<Vec<ClusterNode>, SharedError> {
        let (index, data) = self.node_keys();
        let mut manager = self.manager().await?;
        let values = timeout(
            OP_TIMEOUT,
            Script::new(NODES)
                .key(index)
                .key(data)
                .invoke_async::<Vec<String>>(&mut manager),
        )
        .await
        .map_err(|_| SharedError::Unavailable)?
        .map_err(|_| SharedError::Unavailable)?;
        if values.len() % 2 != 0 || values.len() > 512 {
            return Err(SharedError::Unavailable);
        }
        let mut nodes = Vec::with_capacity(values.len() / 2);
        for row in values.as_chunks::<2>().0 {
            let metadata: NodeMetadata =
                serde_json::from_str(&row[0]).map_err(|_| SharedError::Unavailable)?;
            let last_seen_unix_ms = row[1].parse().map_err(|_| SharedError::Unavailable)?;
            if !valid_node_id(&metadata.node_id)
                || !valid_instance(&metadata.instance)
                || !valid_revision(&metadata.revision)
            {
                return Err(SharedError::Unavailable);
            }
            nodes.push(ClusterNode {
                node_id: metadata.node_id,
                instance: metadata.instance,
                revision: metadata.revision,
                last_seen_unix_ms,
            });
        }
        Ok(nodes)
    }
    pub async fn remove_node(&self, instance: &str) -> Result<(), SharedError> {
        if !valid_instance(instance) {
            return Err(SharedError::Unavailable);
        }
        let (index, data) = self.node_keys();
        let mut manager = self.manager().await?;
        let result = timeout(
            OP_TIMEOUT,
            Script::new(REMOVE_NODE)
                .key(index)
                .key(data)
                .arg(instance)
                .invoke_async::<i64>(&mut manager),
        )
        .await;
        if matches!(result, Ok(Ok(1))) {
            Ok(())
        } else {
            Err(SharedError::Unavailable)
        }
    }
    // The authority is durable: a volatile key cannot safely establish ownership.
    pub async fn claim_shared_usage(&self, fingerprint: &str) -> Result<bool, SharedError> {
        if !valid_revision(fingerprint) {
            return Err(SharedError::Unavailable);
        }
        let key = self.key("cluster", &["shared-usage"], "authority");
        let mut manager = self.manager().await?;
        let result = timeout(
            OP_TIMEOUT,
            Script::new(
                r#"
                local old=redis.call('GET',KEYS[1])
                if not old then redis.call('SET',KEYS[1],ARGV[1]); return 1 end
                if redis.call('PTTL',KEYS[1]) ~= -1 then return -1 end
                if old == ARGV[1] then return 1 else return 0 end
            "#,
            )
            .key(key)
            .arg(fingerprint)
            .invoke_async::<i64>(&mut manager),
        )
        .await;
        match result {
            Ok(Ok(1)) => Ok(true),
            Ok(Ok(0)) => Ok(false),
            _ => Err(SharedError::Unavailable),
        }
    }

    pub async fn verify_shared_usage(&self, fingerprint: &str) -> Result<bool, SharedError> {
        if !valid_revision(fingerprint) {
            return Err(SharedError::Unavailable);
        }
        let key = self.key("cluster", &["shared-usage"], "authority");
        let mut manager = self.manager().await?;
        let result = timeout(
            OP_TIMEOUT,
            Script::new(
                r#"
                local old=redis.call('GET',KEYS[1])
                if not old then return 0 end
                if redis.call('PTTL',KEYS[1]) ~= -1 then return -1 end
                if old == ARGV[1] then return 1 else return 0 end
            "#,
            )
            .key(key)
            .arg(fingerprint)
            .invoke_async::<i64>(&mut manager),
        )
        .await;
        match result {
            Ok(Ok(1)) => Ok(true),
            Ok(Ok(0)) => Ok(false),
            _ => Err(SharedError::Unavailable),
        }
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
        let millis = ttl_millis(duration)?;
        let (key, epoch) = match scope {
            crate::routing::Scope::Upstream => (
                self.key("upstream", &[upstream], "cooldown"),
                self.key("upstream", &[upstream], "probe_epoch"),
            ),
            crate::routing::Scope::Account => (
                self.key("account", &[upstream, account], "cooldown"),
                self.key("account", &[upstream, account], "probe_epoch"),
            ),
        };
        let mut manager = self.manager().await?;
        match timeout(
            OP_TIMEOUT,
            Script::new(COOLDOWN)
                .key(key)
                .key(epoch)
                .arg(millis)
                .invoke_async::<i64>(&mut manager),
        )
        .await
        {
            Ok(Ok(1)) => Ok(()),
            _ => Err(SharedError::Unavailable),
        }
    }
    fn probe_keys(&self, key: &ProbeKey<'_>) -> Result<[String; 6], SharedError> {
        if [key.upstream, key.account, key.generation]
            .iter()
            .any(|value| {
                value.is_empty() || value.len() > 512 || value.chars().any(char::is_control)
            })
        {
            return Err(SharedError::Unavailable);
        }
        Ok([
            self.key(
                "probe",
                &[key.upstream, key.account, key.generation],
                "lease",
            ),
            self.key(
                "probe",
                &[key.upstream, key.account, key.generation],
                "sample",
            ),
            self.key("upstream", &[key.upstream], "probe_epoch"),
            self.key("account", &[key.upstream, key.account], "probe_epoch"),
            self.key("upstream", &[key.upstream], "cooldown"),
            self.key("account", &[key.upstream, key.account], "cooldown"),
        ])
    }
    pub async fn poll_probe(&self, key: ProbeKey<'_>) -> Result<ProbeAction, SharedError> {
        let keys = self.probe_keys(&key)?;
        let token = uuid::Uuid::new_v4().to_string();
        let mut manager = self.manager().await?;
        let script = Script::new(POLL_PROBE);
        let mut invoke = script.prepare_invoke();
        for key in keys {
            invoke.key(key);
        }
        let result = timeout(
            OP_TIMEOUT,
            invoke
                .arg(&token)
                .invoke_async::<(u8, String, String)>(&mut manager),
        )
        .await
        .map_err(|_| SharedError::Unavailable)?
        .map_err(|_| SharedError::Unavailable)?;
        match result {
            (0, _, _) => Ok(ProbeAction::Wait),
            (1, returned, _) if returned == token => Ok(ProbeAction::Run(token)),
            (2, token, result) if valid_instance(&token) && result.len() <= 1024 * 1024 => {
                Ok(ProbeAction::Sample { token, result })
            }
            _ => Err(SharedError::Unavailable),
        }
    }
    pub async fn complete_probe(
        &self,
        key: ProbeKey<'_>,
        token: &str,
        result: &str,
        interval: Duration,
    ) -> Result<bool, SharedError> {
        if !valid_instance(token) || result.len() > 1024 * 1024 {
            return Err(SharedError::Unavailable);
        }
        let millis = ttl_millis(interval)?;
        let keys = self.probe_keys(&key)?;
        let mut manager = self.manager().await?;
        let script = Script::new(COMPLETE_PROBE);
        let mut invoke = script.prepare_invoke();
        for key in keys {
            invoke.key(key);
        }
        match timeout(
            OP_TIMEOUT,
            invoke
                .arg(token)
                .arg(result)
                .arg(millis)
                .invoke_async::<i64>(&mut manager),
        )
        .await
        {
            Ok(Ok(1)) => Ok(true),
            Ok(Ok(0)) => Ok(false),
            _ => Err(SharedError::Unavailable),
        }
    }
    pub async fn invalidate_probe(
        &self,
        upstream: &str,
        account: &str,
        scope: crate::routing::Scope,
    ) -> Result<(), SharedError> {
        if [upstream, account].iter().any(|value| {
            value.is_empty() || value.len() > 512 || value.chars().any(char::is_control)
        }) {
            return Err(SharedError::Unavailable);
        }
        let key = match scope {
            crate::routing::Scope::Upstream => self.key("upstream", &[upstream], "probe_epoch"),
            crate::routing::Scope::Account => {
                self.key("account", &[upstream, account], "probe_epoch")
            }
        };
        let mut manager = self.manager().await?;
        match timeout(
            OP_TIMEOUT,
            Script::new(INVALIDATE_PROBE)
                .key(key)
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
        held.token_receipts.clear();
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
        let ip = match (config.ip.as_ref(), ticket.identity.ip) {
            (Some(_), None) => return Err(SharedError::Unavailable),
            (_, ip) => ip.map(|ip| ip.to_string()).unwrap_or_default(),
        };
        let ip_r = self.key("ip", &[&ip], "rate");
        let ip_c = self.key("ip", &[&ip], "concurrency");
        let ip_registry = self.key("ip", &[], "registry");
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
        let (cr, cc) = limits(
            config
                .callers
                .get(ticket.caller)
                .or(ticket.identity.caller_limits.as_ref()),
        );
        let (mr, mc) = limits(config.models.get(ticket.alias));
        let (ar, ac) = limits(
            config
                .accounts
                .get(ticket.upstream)
                .and_then(|v| v.get(ticket.account)),
        );
        let rules: Vec<_> = config
            .rules
            .iter()
            .filter(|rule| {
                rule.matches(
                    ticket.caller,
                    ticket.alias,
                    Some(ticket.upstream),
                    ticket.identity,
                )
            })
            .collect();
        let rule_keys: Vec<_> = rules
            .iter()
            .map(|rule| {
                (
                    self.key("policy", &[&rule.id], "rate"),
                    self.key("policy", &[&rule.id], "concurrency"),
                    self.key("policy", &[&rule.id], "tokens"),
                    self.key("policy", &[&rule.id], "token-amounts"),
                )
            })
            .collect();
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
        for (rate, concurrent, tokens, amounts) in &rule_keys {
            invoke.key(rate).key(concurrent).key(tokens).key(amounts);
        }
        for key in &held.extra_keys {
            invoke.key(key);
        }
        invoke.key(&ip_r).key(&ip_c).key(&ip_registry);
        invoke
            .arg(&id)
            .arg(&attempt)
            .arg(if held.charged { 1 } else { 0 })
            .arg(cr)
            .arg(cc)
            .arg(mr)
            .arg(mc)
            .arg(ar)
            .arg(ac)
            .arg(rules.len());
        for rule in &rules {
            let (rate, concurrent) = limits(Some(&rule.limits));
            invoke
                .arg(rate)
                .arg(concurrent)
                .arg(u8::from(rule.shadow))
                .arg(u8::from(rule.upstream.is_some()));
            let (reserve, maximums) = rule.tokens.as_ref().map_or(([0; 3], [0; 3]), |limits| {
                (limits.reserves(), limits.maximums())
            });
            invoke
                .arg(reserve[0])
                .arg(reserve[1])
                .arg(maximums[0])
                .arg(maximums[1])
                .arg(maximums[2]);
        }
        let (ir, ic) = limits(config.ip.as_ref());
        invoke.arg(ir).arg(ic).arg(hashed(&[&ip]));
        let mut pending_keys: Vec<_> = rule_keys
            .iter()
            .enumerate()
            .filter(|(index, _)| !held.charged || rules[*index].upstream.is_some())
            .map(|(_, (_, key, _, _))| key.clone())
            .collect();
        pending_keys.push(account_c.clone());
        if !held.charged {
            pending_keys.extend([caller_c.clone(), model_c.clone(), ip_c.clone()]);
        }
        let mut pending = PendingRelease {
            manager: manager.clone(),
            tracker: self.releases.clone(),
            id: id.clone(),
            keys: Some(pending_keys),
        };
        let result = timeout(OP_TIMEOUT, invoke.invoke_async::<Vec<u64>>(&mut manager)).await;
        let result = match result {
            Ok(Ok(value)) if value.len() >= 3 => value,
            _ => return Err(SharedError::Unavailable),
        };
        let (scope, kind, seconds) = (result[0], result[1], result[2]);
        for hit in result[3..].as_chunks::<3>().0 {
            if let Some(rule) = hit[0].checked_sub(1).and_then(|i| rules.get(i as usize)) {
                tracing::info!(event="traffic_policy_hit", policy=%rule.id, scope=rule.scope(), kind=if hit[1]==1 {"rate"} else if hit[1]==3 {"token"} else {"concurrency"}, shadow=true, request_id=ticket.id);
                crate::metrics::traffic_hit(
                    rule.scope(),
                    if hit[1] == 1 {
                        "rate"
                    } else if hit[1] == 3 {
                        "token"
                    } else {
                        "concurrency"
                    },
                    true,
                );
            }
        }
        pending.keys = None;
        if scope == 4 {
            return match kind {
                1 => Err(SharedError::Cooling {
                    upstream: true,
                    remaining_ms: seconds,
                }),
                2 => Err(SharedError::Cooling {
                    upstream: false,
                    remaining_ms: seconds,
                }),
                _ => Err(SharedError::Unavailable),
            };
        }
        if scope != 0 {
            let scope = match scope {
                1 => "caller",
                2 => "model",
                3 => "account",
                6 => {
                    crate::metrics::traffic_hit(
                        "ip",
                        if kind == 1 {
                            "rate"
                        } else if kind == 2 {
                            "concurrency"
                        } else {
                            "capacity"
                        },
                        false,
                    );
                    "ip"
                }
                value if value >= 7 => {
                    let rule = rules
                        .get((value - 7) as usize)
                        .ok_or(SharedError::Unavailable)?;
                    tracing::info!(event="traffic_policy_hit", policy=%rule.id, scope=rule.scope(), shadow=false, request_id=ticket.id);
                    crate::metrics::traffic_hit(
                        rule.scope(),
                        if kind == 1 {
                            "rate"
                        } else if kind == 3 {
                            "token"
                        } else {
                            "concurrency"
                        },
                        false,
                    );
                    rule.scope()
                }
                _ => return Err(SharedError::Unavailable),
            };
            let (kind, retry_after) = match kind {
                1 => ("rate", Some(seconds)),
                2 => ("concurrency", None),
                3 => ("token", Some(seconds)),
                4 => ("capacity", None),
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
        held.ip_key = ip_c;
        held.account_key = account_c;
        for (rule, (_, _, tokens, amounts)) in rules.iter().zip(&rule_keys) {
            if rule.tokens.is_some() {
                held.token_receipts.push(TokenReceipt {
                    manager: held.manager.as_ref().unwrap().clone(),
                    tasks: self.releases.clone(),
                    keys: (tokens.clone(), amounts.clone()),
                    id: attempt.clone(),
                    actual: String::new(),
                });
            }
        }
        held.extra_keys = rule_keys.into_iter().map(|(_, key, _, _)| key).collect();
        held.attempts = number;
        held.charged = true;
        Ok(())
    }
}

impl DistributedTraffic {
    pub(crate) async fn lock_resource(
        &self,
        caller: &str,
        id: &str,
    ) -> Result<SharedResourceLease, SharedError> {
        let mut lease = SharedResourceLease {
            manager: self.manager().await?,
            tasks: self.releases.clone(),
            key: self.key("managed-resource", &[caller, id], "lease"),
            token: uuid::Uuid::new_v4().simple().to_string(),
            live: Arc::new(AtomicBool::new(false)),
            stop: CancellationToken::new(),
        };
        loop {
            let mut set = redis::cmd("SET");
            set.arg(&lease.key)
                .arg(&lease.token)
                .arg("NX")
                .arg("PX")
                .arg(RESOURCE_LEASE_MILLIS);
            match timeout(
                OP_TIMEOUT,
                set.query_async::<Option<String>>(&mut lease.manager),
            )
            .await
            {
                Ok(Ok(Some(result))) if result == "OK" => {
                    lease.live.store(true, Ordering::Release);
                    lease.maintain();
                    return Ok(lease);
                }
                Ok(Ok(None)) => tokio::time::sleep(Duration::from_millis(50)).await,
                _ => return Err(SharedError::Unavailable),
            }
        }
    }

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
            let mut keys = vec![
                self.caller_key.clone(),
                self.model_key.clone(),
                self.ip_key.clone(),
                self.account_key.clone(),
            ];
            keys.append(&mut self.extra_keys);
            release(manager, tasks, keys, hashed(&[&self.id]));
        }
    }
}
