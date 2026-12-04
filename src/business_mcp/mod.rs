//! Business MCP proxy: lets existing caller keys use a fixed, approved set of
//! tools on registered remote MCP services.
//!
//! Callers authenticate with the same Bearer keys as inference. They are not
//! administrators and never see administrator MCP tools, and the upstream
//! credential is a separate configured secret that is never shown to callers.
mod call;
mod config;
mod http;
mod schema;
mod session;
mod upstream;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
pub use config::Config;
use config::{Principal, Tool};
pub(crate) use http::{calls, delete, get, post, status};
use ring::hmac;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

/// How long a previously verified catalog keeps serving calls while the
/// upstream cannot be reached for re-verification.
const VERIFIED_GRACE: Duration = Duration::from_secs(300);
const MAX_CONTROL_KEYS: usize = 4096;
const MAX_CURSOR: usize = 512;
const MAX_REPORTED_TOOLS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ToolState {
    /// Not yet compared with the upstream catalog.
    Unverified,
    Verified,
    /// The upstream schema differs from the approved one.
    SchemaChanged,
    MissingUpstream,
}

impl ToolState {
    fn label(self) -> &'static str {
        match self {
            Self::Unverified => "unverified",
            Self::Verified => "verified",
            Self::SchemaChanged => "schema_changed",
            Self::MissingUpstream => "missing_upstream",
        }
    }

    fn needs_review(self) -> bool {
        matches!(self, Self::SchemaChanged | Self::MissingUpstream)
    }

    /// Only tools whose upstream schema was just compared with the approved
    /// one are offered to callers.
    fn listed(self) -> bool {
        self == Self::Verified
    }
}

impl Catalog {
    /// A verification older than the grace period no longer counts, even when
    /// no refresh ran since.
    fn effective(&self, name: &str) -> ToolState {
        match self.states.get(name).copied() {
            Some(ToolState::Verified)
                if self
                    .verified
                    .is_none_or(|at| at.elapsed() >= VERIFIED_GRACE) =>
            {
                ToolState::Unverified
            }
            Some(state) => state,
            None => ToolState::MissingUpstream,
        }
    }
}

#[derive(Default)]
struct Catalog {
    checked: Option<Instant>,
    verified: Option<Instant>,
    states: BTreeMap<String, ToolState>,
    unapproved: Vec<String>,
    error: Option<&'static str>,
}

pub(crate) struct ServiceRuntime {
    pub client: upstream::Client,
    refresh: tokio::sync::Mutex<()>,
    catalog: Mutex<Catalog>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SlotError {
    Full,
    Timeout,
}

/// One of a key's concurrent-call slots; released on drop.
pub(crate) struct KeySlot {
    runtime: Arc<Runtime>,
    key: String,
}

impl Drop for KeySlot {
    fn drop(&mut self) {
        let mut calls = self
            .runtime
            .key_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(count) = calls.get_mut(&self.key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                calls.remove(&self.key);
            }
        }
    }
}

struct Queued<'a>(&'a AtomicUsize);
impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) struct Runtime {
    pub config: Config,
    pub generation: String,
    services: BTreeMap<String, ServiceRuntime>,
    index: BTreeMap<String, String>,
    pub sessions: session::Registry,
    slots: Arc<Semaphore>,
    queued: AtomicUsize,
    control: Mutex<HashMap<String, (Instant, u32)>>,
    key_calls: Mutex<HashMap<String, usize>>,
    cursor_key: hmac::Key,
    epoch: AtomicU64,
}

fn read_credential(name: &str) -> Result<String, String> {
    let value = std::env::var(name).map_err(|_| "missing upstream credential".to_owned())?;
    // Short values would make result redaction match ordinary text.
    if value.len() < 8 || !value.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err("invalid upstream credential".into());
    }
    Ok(value)
}

impl Runtime {
    pub fn load(config: &Config, egress: Option<&crate::egress::Policy>) -> Result<Self, String> {
        let policy = egress.ok_or("business MCP requires an egress policy")?;
        let http = policy
            .http(
                reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .connect_timeout(Duration::from_secs(5)),
            )?
            .build()
            .map_err(|_| "could not build business MCP client")?;
        let bounds = upstream::Bounds {
            response_bytes: config.max_response_bytes,
            event_bytes: config.max_event_bytes,
            stream_bytes: config.max_stream_bytes,
            idle: Duration::from_secs(config.stream_idle_seconds),
            write: Duration::from_secs(config.write_timeout_seconds),
            max_progress: config.max_progress_events,
        };
        let mut services = BTreeMap::new();
        let mut index = BTreeMap::new();
        for (id, service) in &config.services {
            let client = upstream::Client::new(
                http.clone(),
                service.endpoint_url()?,
                read_credential(&service.credential_env)?,
                bounds,
            );
            let states = service
                .tools
                .keys()
                .map(|name| (name.clone(), ToolState::Unverified))
                .collect();
            for name in service.tools.keys() {
                index.insert(name.clone(), id.clone());
            }
            services.insert(
                id.clone(),
                ServiceRuntime {
                    client,
                    refresh: tokio::sync::Mutex::new(()),
                    catalog: Mutex::new(Catalog {
                        states,
                        ..Catalog::default()
                    }),
                },
            );
        }
        let mut secret = [0_u8; 32];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut secret)
            .map_err(|_| "could not seed business MCP cursors")?;
        Ok(Self {
            generation: config.generation(),
            config: config.clone(),
            services,
            index,
            sessions: session::Registry::default(),
            slots: Arc::new(Semaphore::new(config.max_concurrent_calls)),
            queued: AtomicUsize::new(0),
            control: Mutex::new(HashMap::new()),
            key_calls: Mutex::new(HashMap::new()),
            cursor_key: hmac::Key::new(hmac::HMAC_SHA256, &secret),
            epoch: AtomicU64::new(0),
        })
    }

    pub fn tool(&self, name: &str) -> Option<(&str, &Tool)> {
        let service = self.index.get(name)?;
        let tool = self.config.services.get(service)?.tools.get(name)?;
        Some((service.as_str(), tool))
    }

    pub fn service(&self, id: &str) -> Option<&ServiceRuntime> {
        self.services.get(id)
    }

    pub fn state(&self, name: &str) -> ToolState {
        let Some(service) = self.index.get(name).and_then(|id| self.services.get(id)) else {
            return ToolState::MissingUpstream;
        };
        service
            .catalog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .effective(name)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Approved tools this identity may see, in name order. Tools awaiting
    /// review are hidden so clients never act on a schema nobody approved.
    pub fn visible(&self, who: &Principal<'_>) -> Vec<(&str, &Tool)> {
        // The index is ordered, so the page order is stable across calls.
        self.index
            .keys()
            .filter_map(|name| self.tool(name).map(|(_, tool)| (name.as_str(), tool)))
            .filter(|(name, tool)| tool.permits(who) && self.state(name).listed())
            .collect()
    }

    pub fn stale(&self, service: &str) -> bool {
        let ttl = Duration::from_secs(self.config.discovery_ttl_seconds);
        self.services.get(service).is_none_or(|service| {
            service
                .catalog
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checked
                .is_none_or(|at| at.elapsed() >= ttl)
        })
    }

    /// Compares the upstream catalog with the approved tools. Concurrent
    /// callers share one refresh, and a failed refresh is not retried until
    /// the discovery interval passes.
    pub async fn refresh(&self, id: &str) {
        let Some(service) = self.services.get(id) else {
            return;
        };
        let _single_flight = service.refresh.lock().await;
        if !self.stale(id) {
            return;
        }
        let deadline = tokio::time::Instant::now()
            + Duration::from_secs(self.config.call_timeout_seconds.min(10));
        let cancel = CancellationToken::new();
        let listed = async {
            let session = service.client.open(deadline, &cancel).await?;
            let listed = service.client.list_tools(&session, deadline, &cancel).await;
            service.client.close(&session).await;
            listed
        }
        .await;
        let approved = &self.config.services[id];
        let mut catalog = service.catalog.lock().unwrap_or_else(|e| e.into_inner());
        catalog.checked = Some(Instant::now());
        let before = catalog.states.clone();
        match listed {
            Ok(tools) => {
                let (states, unapproved) = evaluate(approved, &tools);
                catalog.states = states;
                catalog.unapproved = unapproved;
                catalog.verified = Some(Instant::now());
                catalog.error = None;
            }
            Err(error) => {
                catalog.error = Some(match error.kind {
                    upstream::Failure::Timeout => "timeout",
                    upstream::Failure::Redirected => "redirect_denied",
                    upstream::Failure::Rejected => "rejected",
                    upstream::Failure::TooLarge => "too_large",
                    upstream::Failure::Protocol => "protocol",
                    _ => "unavailable",
                });
                if catalog
                    .verified
                    .is_none_or(|at| at.elapsed() >= VERIFIED_GRACE)
                {
                    for state in catalog.states.values_mut() {
                        if !state.needs_review() {
                            *state = ToolState::Unverified;
                        }
                    }
                }
            }
        }
        if catalog.states != before {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Anti-abuse bound for initialize, list and ping, kept per identity key.
    pub fn control_allowed(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut control = self.control.lock().unwrap_or_else(|e| e.into_inner());
        if control.len() >= MAX_CONTROL_KEYS && !control.contains_key(key) {
            control.retain(|_, (start, _)| now.duration_since(*start) < Duration::from_secs(60));
            if control.len() >= MAX_CONTROL_KEYS {
                return false;
            }
        }
        let entry = control.entry(key.to_owned()).or_insert((now, 0));
        if now.duration_since(entry.0) >= Duration::from_secs(60) {
            *entry = (now, 0);
        }
        entry.1 = entry.1.saturating_add(1);
        entry.1 <= self.config.control_requests_per_minute
    }

    /// Takes a global call slot, queueing briefly when all are busy.
    pub async fn slot(&self) -> Result<OwnedSemaphorePermit, SlotError> {
        if let Ok(permit) = Arc::clone(&self.slots).try_acquire_owned() {
            return Ok(permit);
        }
        if self.queued.fetch_add(1, Ordering::AcqRel) >= self.config.max_queued_calls {
            self.queued.fetch_sub(1, Ordering::AcqRel);
            return Err(SlotError::Full);
        }
        let _queued = Queued(&self.queued);
        match timeout(
            Duration::from_millis(self.config.queue_timeout_ms),
            Arc::clone(&self.slots).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            _ => Err(SlotError::Timeout),
        }
    }

    /// Takes one of the key's concurrent-call slots before any global slot, so
    /// a single key cannot starve everyone else.
    pub fn key_slot(self: &Arc<Self>, key: &str) -> Option<KeySlot> {
        let mut calls = self.key_calls.lock().unwrap_or_else(|e| e.into_inner());
        let count = calls.entry(key.to_owned()).or_insert(0);
        if *count >= self.config.max_concurrent_calls_per_key {
            return None;
        }
        *count += 1;
        Some(KeySlot {
            runtime: Arc::clone(self),
            key: key.to_owned(),
        })
    }

    fn identity_tag(who: &Principal<'_>) -> String {
        let digest = Sha256::digest(format!("{}\0{}", who.caller, who.key).as_bytes());
        digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
    }

    /// Pagination cursor naming the last tool returned. It is signed and bound
    /// to the identity, the configuration and the visible tool set.
    pub fn sign_cursor(&self, who: &Principal<'_>, after: &str) -> String {
        let payload = format!(
            "{}:{}:{}:{after}",
            self.generation,
            self.epoch(),
            Self::identity_tag(who)
        );
        let tag = hmac::sign(&self.cursor_key, payload.as_bytes());
        format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(payload),
            URL_SAFE_NO_PAD.encode(tag.as_ref())
        )
    }

    pub fn verify_cursor(&self, who: &Principal<'_>, cursor: &str) -> Option<String> {
        if cursor.len() > MAX_CURSOR {
            return None;
        }
        let (payload, tag) = cursor.split_once('.')?;
        let payload = URL_SAFE_NO_PAD.decode(payload).ok()?;
        let tag = URL_SAFE_NO_PAD.decode(tag).ok()?;
        hmac::verify(&self.cursor_key, &payload, &tag).ok()?;
        let payload = String::from_utf8(payload).ok()?;
        let mut parts = payload.splitn(4, ':');
        let (generation, epoch, identity, after) =
            (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        (generation == self.generation
            && epoch == self.epoch().to_string()
            && identity == Self::identity_tag(who))
        .then(|| after.to_owned())
    }

    /// Closes a session: cancels its calls and ends its upstream sessions.
    pub fn retire(self: &Arc<Self>, session: Arc<session::Session>) {
        session.closed.cancel();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let runtime = Arc::clone(self);
        handle.spawn(async move {
            let upstream = session.upstream.lock().await;
            for (service, opened) in upstream.iter() {
                if let Some(service) = runtime.services.get(service) {
                    service.client.close(opened).await;
                }
            }
        });
    }

    pub fn sweep(self: &Arc<Self>) {
        let ttl = Duration::from_secs(self.config.session_ttl_seconds);
        for session in self.sessions.sweep(ttl) {
            self.retire(session);
        }
    }

    /// Closes sessions whose key, member or team is definitely no longer
    /// allowed, which also cancels their running calls. A lookup that fails or
    /// times out never closes anything; every request still re-checks itself.
    pub async fn revalidate(self: &Arc<Self>, g: &crate::gateway::Gateway) {
        let sessions = self.sessions.all();
        let mut identities: HashMap<&str, &session::Session> = HashMap::new();
        for session in &sessions {
            identities.entry(session.key.as_str()).or_insert(session);
        }
        let lookups = identities.values().map(|session| async {
            let verdict = timeout(
                Duration::from_secs(2),
                g.auth.dispatcher(session.digest).check(&session.caller),
            )
            .await;
            (session.key.as_str(), verdict)
        });
        let Ok(verdicts) = timeout(
            Duration::from_secs(5),
            futures_util::future::join_all(lookups),
        )
        .await
        else {
            return;
        };
        let denied: Vec<&str> = verdicts
            .into_iter()
            .filter(|(_, verdict)| matches!(verdict, Ok(Ok(false))))
            .map(|(key, _)| key)
            .collect();
        for session in &sessions {
            if denied.contains(&session.key.as_str())
                && let Some(session) = self.sessions.discard(&session.id)
            {
                tracing::info!(event = "business_mcp_session_revoked", caller = %session.caller);
                self.retire(session);
            }
        }
    }

    pub fn in_flight(&self) -> usize {
        self.config.max_concurrent_calls - self.slots.available_permits()
    }

    /// Read-only view for administrators; it carries no credentials, tool
    /// arguments or results.
    pub fn status(&self) -> Value {
        let services: Vec<Value> = self
            .config
            .services
            .iter()
            .map(|(id, approved)| {
                let runtime = &self.services[id];
                let catalog = runtime.catalog.lock().unwrap_or_else(|e| e.into_inner());
                let tools: Vec<Value> = approved
                    .tools
                    .iter()
                    .map(|(name, tool)| {
                        let state = catalog.effective(name);
                        json!({"name":name,"remote_name":tool.remote_name,
                            "state":state.label(),"needs_review":state.needs_review(),
                            "price_micros":tool.price_micros,"callers":tool.callers,
                            "teams":tool.teams.len(),"members":tool.members.len(),"keys":tool.keys.len()})
                    })
                    .collect();
                let endpoint = approved.endpoint_url().ok().map(|url| {
                    format!(
                        "{}://{}{}{}",
                        url.scheme(),
                        url.host_str().unwrap_or(""),
                        url.port().map(|port| format!(":{port}")).unwrap_or_default(),
                        url.path()
                    )
                });
                json!({"id":id,"endpoint":endpoint,"tools":tools,
                    "checked_seconds_ago":catalog.checked.map(|at| at.elapsed().as_secs()),
                    "last_error":catalog.error,
                    "unapproved_upstream_tools":catalog.unapproved})
            })
            .collect();
        json!({"enabled":true,"generation":self.generation,"epoch":self.epoch(),
            "sessions":self.sessions.len(),"calls_in_flight":self.in_flight(),"services":services})
    }
}

/// Derives each approved tool's state from the tools the upstream reports.
fn evaluate(
    approved: &config::Service,
    upstream: &[Value],
) -> (BTreeMap<String, ToolState>, Vec<String>) {
    let reported: HashMap<&str, &Value> = upstream
        .iter()
        .filter_map(|tool| Some((tool.get("name")?.as_str()?, tool)))
        .collect();
    let states = approved
        .tools
        .iter()
        .map(|(name, tool)| {
            let state = match reported.get(tool.remote_name.as_str()) {
                None => ToolState::MissingUpstream,
                Some(found)
                    if found.get("inputSchema") == Some(&tool.input_schema)
                        && found.get("outputSchema").filter(|schema| !schema.is_null())
                            == tool.output_schema.as_ref() =>
                {
                    ToolState::Verified
                }
                Some(_) => ToolState::SchemaChanged,
            };
            (name.clone(), state)
        })
        .collect();
    let known: Vec<&str> = approved
        .tools
        .values()
        .map(|t| t.remote_name.as_str())
        .collect();
    let mut unapproved: Vec<String> = reported
        .keys()
        .filter(|name| !known.contains(name))
        .map(|name| {
            // Upstream names are untrusted text shown to administrators.
            if name.len() <= 128
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
            {
                (*name).to_owned()
            } else {
                "<invalid name>".to_owned()
            }
        })
        .collect();
    unapproved.sort();
    unapproved.dedup();
    unapproved.truncate(MAX_REPORTED_TOOLS);
    (states, unapproved)
}

/// Periodically revokes sessions of identities that lost access, so a revoked
/// key stops holding session slots and running calls.
pub(crate) async fn watch(g: Arc<crate::gateway::Gateway>) {
    let Some(runtime) = g.business_mcp.clone() else {
        return;
    };
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    loop {
        tick.tick().await;
        runtime.revalidate(&g).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service() -> config::Service {
        let cfg: crate::config::Config =
            toml::from_str(include_str!("../../examples/business-mcp.toml")).unwrap();
        cfg.business_mcp.unwrap().services["crm"].clone()
    }

    #[test]
    fn upstream_changes_pause_only_the_affected_tool() {
        let approved = service();
        let (name, tool) = approved.tools.iter().next().unwrap();
        let same = json!({"name":tool.remote_name,"inputSchema":tool.input_schema,
            "outputSchema":tool.output_schema});
        let mut tools = vec![same.clone(), json!({"name":"surprise","inputSchema":{}})];
        let (states, unapproved) = evaluate(&approved, &tools);
        assert_eq!(states[name], ToolState::Verified);
        assert_eq!(unapproved, vec!["surprise".to_owned()]);
        let mut changed = same;
        changed["inputSchema"]["properties"]["extra"] = json!({"type":"string"});
        tools[0] = changed;
        assert_eq!(
            evaluate(&approved, &tools).0[name],
            ToolState::SchemaChanged
        );
        assert_eq!(evaluate(&approved, &[]).0[name], ToolState::MissingUpstream);
        let hostile = [json!({"name":"bad\nname"})];
        assert_eq!(
            evaluate(&approved, &hostile).1,
            vec!["<invalid name>".to_owned()]
        );
    }

    fn runtime() -> Runtime {
        let cfg: crate::config::Config =
            toml::from_str(include_str!("../../examples/business-mcp.toml")).unwrap();
        let config = cfg.business_mcp.unwrap();
        Runtime {
            generation: config.generation(),
            services: BTreeMap::new(),
            index: BTreeMap::new(),
            sessions: session::Registry::default(),
            slots: Arc::new(Semaphore::new(1)),
            queued: AtomicUsize::new(0),
            control: Mutex::new(HashMap::new()),
            key_calls: Mutex::new(HashMap::new()),
            cursor_key: hmac::Key::new(hmac::HMAC_SHA256, &[7; 32]),
            epoch: AtomicU64::new(0),
            config,
        }
    }

    #[test]
    fn cursors_are_bound_to_identity_generation_and_epoch() {
        let rt = runtime();
        let who = Principal {
            caller: "a",
            team: None,
            member: None,
            key: "k",
        };
        let other = Principal {
            caller: "a",
            team: None,
            member: None,
            key: "k2",
        };
        let cursor = rt.sign_cursor(&who, "crm_lookup");
        assert_eq!(
            rt.verify_cursor(&who, &cursor).as_deref(),
            Some("crm_lookup")
        );
        assert!(rt.verify_cursor(&other, &cursor).is_none());
        assert!(rt.verify_cursor(&who, &format!("{cursor}x")).is_none());
        assert!(
            rt.verify_cursor(&who, &"x".repeat(MAX_CURSOR + 1))
                .is_none()
        );
        rt.epoch.fetch_add(1, Ordering::AcqRel);
        assert!(rt.verify_cursor(&who, &cursor).is_none());
    }

    #[test]
    fn control_requests_have_their_own_bound() {
        let mut rt = runtime();
        rt.config.control_requests_per_minute = 2;
        assert!(rt.control_allowed("a"));
        assert!(rt.control_allowed("a"));
        assert!(!rt.control_allowed("a"));
        assert!(rt.control_allowed("b"));
    }

    #[tokio::test]
    async fn call_slots_queue_then_fail_closed() {
        let mut rt = runtime();
        rt.config.max_queued_calls = 1;
        rt.config.queue_timeout_ms = 20;
        let held = rt.slot().await.unwrap();
        assert_eq!(rt.slot().await.err(), Some(SlotError::Timeout));
        rt.queued.store(1, Ordering::Release);
        assert_eq!(rt.slot().await.err(), Some(SlotError::Full));
        rt.queued.store(0, Ordering::Release);
        drop(held);
        assert!(rt.slot().await.is_ok());
    }
}
