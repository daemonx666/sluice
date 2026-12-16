//! Shared admission for requests that have no model or upstream account.
//! It uses the same caller, IP and identity-rule keys as inference admission,
//! so Redis-backed quotas stay common across protocols and nodes.
use super::{DistributedTraffic, OP_TIMEOUT, PendingRelease, SharedError, hashed, limits, release};
use crate::traffic::{Identity, Limited, TrafficConfig};
use redis::{Script, aio::ConnectionManager};
use tokio::time::timeout;
use tokio_util::task::TaskTracker;

const ACQUIRE_REQUEST: &str = r#"
local time = redis.call('TIME')
local now = time[1]*1000 + math.floor(time[2]/1000)
local id, attempt = ARGV[1], ARGV[2]
local ttl = 1860000
local cr, cc = tonumber(ARGV[3]), tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now-60000)
redis.call('ZREMRANGEBYSCORE',KEYS[2],'-inf',now)
if cr > 0 and redis.call('ZCARD',KEYS[1]) >= cr then
  local first=redis.call('ZRANGE',KEYS[1],0,0,'WITHSCORES')
  return {1,1,math.max(1,math.ceil((tonumber(first[2])+60000-now)/1000))}
end
if cc > 0 and redis.call('ZCARD',KEYS[2]) >= cc then return {1,2,0} end
local count = tonumber(ARGV[8])
local hits = {}
for i=1,count do
  local k = 6+(i-1)*2
  local a = 9+(i-1)*3
  local rate, concurrent, shadow = tonumber(ARGV[a]), tonumber(ARGV[a+1]), ARGV[a+2]=='1'
  redis.call('ZREMRANGEBYSCORE',KEYS[k],'-inf',now-60000)
  redis.call('ZREMRANGEBYSCORE',KEYS[k+1],'-inf',now)
  local kind, seconds = 0, 0
  if rate > 0 and redis.call('ZCARD',KEYS[k]) >= rate then
    local first=redis.call('ZRANGE',KEYS[k],0,0,'WITHSCORES')
    kind=1; seconds=math.max(1,math.ceil((tonumber(first[2])+60000-now)/1000))
  elseif concurrent > 0 and redis.call('ZCARD',KEYS[k+1]) >= concurrent then kind=2 end
  if kind > 0 then
    if not shadow then return {6+i,kind,seconds} end
    table.insert(hits,i); table.insert(hits,kind); table.insert(hits,seconds)
  end
end
local ir, ic, registry = KEYS[3], KEYS[4], KEYS[5]
local iprate, ipconcurrent, ipmember = tonumber(ARGV[5]), tonumber(ARGV[6]), ARGV[7]
local ip_enabled = iprate > 0 or ipconcurrent > 0
if ip_enabled then
  redis.call('ZREMRANGEBYSCORE',registry,'-inf',now)
  if not redis.call('ZSCORE',registry,ipmember) and redis.call('ZCARD',registry) >= 65536 then return {6,4,0} end
  redis.call('ZREMRANGEBYSCORE',ir,'-inf',now-60000)
  redis.call('ZREMRANGEBYSCORE',ic,'-inf',now)
  if iprate > 0 and redis.call('ZCARD',ir) >= iprate then
    local first=redis.call('ZRANGE',ir,0,0,'WITHSCORES')
    return {6,1,math.max(1,math.ceil((tonumber(first[2])+60000-now)/1000))}
  end
  if ipconcurrent > 0 and redis.call('ZCARD',ic) >= ipconcurrent then return {6,2,0} end
end
if cr > 0 then redis.call('ZADD',KEYS[1],now,attempt); redis.call('PEXPIRE',KEYS[1],61000) end
if cc > 0 then redis.call('ZADD',KEYS[2],now+ttl,id); redis.call('PEXPIRE',KEYS[2],ttl+60000) end
for i=1,count do
  local k = 6+(i-1)*2
  local a = 9+(i-1)*3
  local rate, concurrent = tonumber(ARGV[a]), tonumber(ARGV[a+1])
  if rate > 0 then
    redis.call('ZADD',KEYS[k],now,attempt)
    local excess = redis.call('ZCARD',KEYS[k]) - rate
    if excess > 0 then redis.call('ZREMRANGEBYRANK',KEYS[k],0,excess-1) end
    redis.call('PEXPIRE',KEYS[k],61000)
  end
  if concurrent > 0 then redis.call('ZADD',KEYS[k+1],now+ttl,id); redis.call('PEXPIRE',KEYS[k+1],ttl+60000) end
end
if ip_enabled then
  redis.call('ZADD',registry,now+ttl+60000,ipmember); redis.call('PEXPIRE',registry,ttl+60000)
  if iprate > 0 then redis.call('ZADD',ir,now,attempt); redis.call('PEXPIRE',ir,61000) end
  if ipconcurrent > 0 then redis.call('ZADD',ic,now+ttl,id); redis.call('PEXPIRE',ic,ttl+60000) end
end
local result = {0,0,0}
for _,v in ipairs(hits) do table.insert(result,v) end
return result
"#;

/// Concurrency slots held in Redis for one admitted request; released on drop.
pub(crate) struct SharedRequest {
    manager: ConnectionManager,
    tasks: TaskTracker,
    id: String,
    keys: Vec<String>,
}

impl Drop for SharedRequest {
    fn drop(&mut self) {
        release(
            self.manager.clone(),
            &self.tasks,
            std::mem::take(&mut self.keys),
            self.id.clone(),
        );
    }
}

impl DistributedTraffic {
    pub(crate) async fn acquire_request(
        &self,
        config: &TrafficConfig,
        identity: &Identity,
        request_id: &str,
        caller: &str,
    ) -> Result<SharedRequest, SharedError> {
        if [request_id, caller]
            .iter()
            .any(|v| v.is_empty() || v.len() > 512 || v.chars().any(char::is_control))
        {
            return Err(SharedError::Unavailable);
        }
        let ip = match (config.ip.as_ref(), identity.ip) {
            (Some(_), None) => return Err(SharedError::Unavailable),
            (_, ip) => ip.map(|ip| ip.to_string()).unwrap_or_default(),
        };
        let mut manager = self.manager().await?;
        let caller_r = self.key("caller", &[caller], "rate");
        let caller_c = self.key("caller", &[caller], "concurrency");
        let ip_r = self.key("ip", &[&ip], "rate");
        let ip_c = self.key("ip", &[&ip], "concurrency");
        let ip_registry = self.key("ip", &[], "registry");
        let rules: Vec<_> = config
            .rules
            .iter()
            .filter(|rule| rule.matches_request(caller, identity))
            .collect();
        let rule_keys: Vec<_> = rules
            .iter()
            .map(|rule| {
                (
                    self.key("policy", &[&rule.id], "rate"),
                    self.key("policy", &[&rule.id], "concurrency"),
                )
            })
            .collect();
        let id = hashed(&[request_id]);
        let attempt = hashed(&[request_id, "1"]);
        let (cr, cc) = limits(
            config
                .callers
                .get(caller)
                .or(identity.caller_limits.as_ref()),
        );
        let (ir, ic) = limits(config.ip.as_ref());
        let script = Script::new(ACQUIRE_REQUEST);
        let mut invoke = script.prepare_invoke();
        invoke
            .key(&caller_r)
            .key(&caller_c)
            .key(&ip_r)
            .key(&ip_c)
            .key(&ip_registry);
        for (rate, concurrent) in &rule_keys {
            invoke.key(rate).key(concurrent);
        }
        invoke
            .arg(&id)
            .arg(&attempt)
            .arg(cr)
            .arg(cc)
            .arg(ir)
            .arg(ic)
            .arg(hashed(&[&ip]))
            .arg(rules.len());
        for rule in &rules {
            let (rate, concurrent) = limits(Some(&rule.limits));
            invoke.arg(rate).arg(concurrent).arg(u8::from(rule.shadow));
        }
        let mut keys = vec![caller_c, ip_c];
        keys.extend(rule_keys.into_iter().map(|(_, concurrent)| concurrent));
        // A cancelled caller must not leave a slot behind if the script ran.
        let mut pending = PendingRelease {
            manager: manager.clone(),
            tracker: self.releases.clone(),
            id: id.clone(),
            keys: Some(keys.clone()),
        };
        let result = timeout(OP_TIMEOUT, invoke.invoke_async::<Vec<u64>>(&mut manager)).await;
        let result = match result {
            Ok(Ok(value)) if value.len() >= 3 => value,
            _ => return Err(SharedError::Unavailable),
        };
        pending.keys = None;
        let (scope, kind, seconds) = (result[0], result[1], result[2]);
        for hit in result[3..].as_chunks::<3>().0 {
            if let Some(rule) = hit[0].checked_sub(1).and_then(|i| rules.get(i as usize)) {
                let kind = if hit[1] == 1 { "rate" } else { "concurrency" };
                tracing::info!(event="traffic_policy_hit", policy=%rule.id, scope=rule.scope(), kind, shadow=true, request_id);
                crate::metrics::traffic_hit(rule.scope(), kind, true);
            }
        }
        if scope != 0 {
            let scope = match scope {
                1 => "caller",
                6 => {
                    crate::metrics::traffic_hit(
                        "ip",
                        match kind {
                            1 => "rate",
                            2 => "concurrency",
                            _ => "capacity",
                        },
                        false,
                    );
                    "ip"
                }
                value if value >= 7 => {
                    let rule = rules
                        .get((value - 7) as usize)
                        .ok_or(SharedError::Unavailable)?;
                    tracing::info!(event="traffic_policy_hit", policy=%rule.id, scope=rule.scope(), shadow=false, request_id);
                    crate::metrics::traffic_hit(
                        rule.scope(),
                        if kind == 1 { "rate" } else { "concurrency" },
                        false,
                    );
                    rule.scope()
                }
                _ => return Err(SharedError::Unavailable),
            };
            let (kind, retry_after) = match kind {
                1 => ("rate", Some(seconds)),
                2 => ("concurrency", None),
                4 => ("capacity", None),
                _ => return Err(SharedError::Unavailable),
            };
            return Err(SharedError::Limited(Limited {
                scope,
                kind,
                retry_after,
            }));
        }
        Ok(SharedRequest {
            manager,
            tasks: self.releases.clone(),
            id,
            keys,
        })
    }
}
