use crate::{
    admin_state::AdminError,
    auth::Auth,
    gateway::Gateway,
    relay::{SiteRole, admin_session::SessionAdmin},
};
use axum::{
    Json,
    body::to_bytes,
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    env,
    sync::Arc,
    time::Duration,
};

const MAX_BODY: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ManagementConfig {
    #[serde(default)]
    pub mcp: bool,
    #[serde(default)]
    pub mcp_oauth: Option<crate::mcp_oauth::Config>,
    #[serde(default)]
    pub identity: bool,
    pub admins: BTreeMap<String, AdminSpec>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AdminSpec {
    pub role: Role,
    pub key_env: String,
    write_scopes: Option<BTreeSet<WriteScope>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Viewer,
    Operator,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
enum WriteScope {
    Deployment,
    Finance,
    Identity,
    IdentityTeams,
    IdentityMembers,
    IdentityKeys,
    IdentityInvitations,
    IdentityRoles,
    IdentityRecovery,
    Extensions,
    Configuration,
    Settings,
    Users,
}

impl WriteScope {
    fn for_action(action: &str) -> Option<Self> {
        match action {
            "deployment_modify" | "deployment_enqueue" | "deployment_job_resolve" => {
                Some(Self::Deployment)
            }
            "wallet_adjust"
            | "wallet_refund_create"
            | "voucher_create"
            | "voucher_revoke"
            | "provider_bill_import" => Some(Self::Finance),
            "identity_team_create" | "identity_team_revoke" => Some(Self::IdentityTeams),
            "identity_member_create" | "identity_member_revoke" => Some(Self::IdentityMembers),
            "identity_key_bind" | "identity_key_revoke" => Some(Self::IdentityKeys),
            "identity_invitation_issue" => Some(Self::IdentityInvitations),
            "identity_team_role_set" => Some(Self::IdentityRoles),
            "identity_recovery_issue" => Some(Self::IdentityRecovery),
            "extension_install" | "extension_activate" | "extension_rollback"
            | "extension_invoke" => Some(Self::Extensions),
            "preview" | "cluster_desired_revision" => Some(Self::Configuration),
            "site_settings_update" | "site_keyring_rotate" => Some(Self::Settings),
            "relay_group_create" | "relay_group_update" | "relay_group_delete"
            | "relay_user_create" | "relay_user_update" => Some(Self::Users),
            _ => None,
        }
    }
}

impl AdminSpec {
    pub(crate) fn allows_write(&self, action: &str) -> bool {
        self.role == Role::Operator
            && self.write_scopes.as_ref().is_none_or(|scopes| {
                WriteScope::for_action(action).is_some_and(|scope| {
                    scopes.contains(&scope)
                        || (matches!(
                            scope,
                            WriteScope::IdentityTeams
                                | WriteScope::IdentityMembers
                                | WriteScope::IdentityKeys
                                | WriteScope::IdentityInvitations
                                | WriteScope::IdentityRoles
                                | WriteScope::IdentityRecovery
                        ) && scopes.contains(&WriteScope::Identity))
                })
            })
    }
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

impl ManagementConfig {
    pub fn validate(&self, secret_exists: &impl Fn(&str) -> bool) -> Result<(), String> {
        if self.admins.is_empty() {
            return Err("management admins must not be empty".into());
        }
        if let Some(oauth) = &self.mcp_oauth {
            if !self.mcp {
                return Err("MCP OAuth requires management MCP".into());
            }
            oauth.validate(secret_exists)?;
        }
        for (id, spec) in &self.admins {
            if !valid_id(id)
                || spec.key_env.is_empty()
                || spec.key_env.trim() != spec.key_env
                || spec.key_env.chars().any(char::is_control)
                || !secret_exists(&spec.key_env)
                || (spec.role != Role::Operator && spec.write_scopes.is_some())
            {
                return Err("invalid management administrator configuration".into());
            }
        }
        Ok(())
    }
}

pub struct AdminAuth {
    pub(crate) mcp_oauth: Option<crate::mcp_oauth::OAuth>,
    credentials: Vec<(String, Role, String)>,
}

impl AdminAuth {
    pub fn load(
        config: &ManagementConfig,
        callers: &Auth,
        budget_admin: Option<&str>,
    ) -> Result<Self, String> {
        config.validate(&|name| env::var(name).is_ok())?;
        let mut credentials = Vec::new();
        for (id, spec) in &config.admins {
            let key = env::var(&spec.key_env)
                .map_err(|_| "missing management administrator credential".to_string())?;
            if key.is_empty() || !key.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
                return Err("invalid management administrator credential".into());
            }
            if budget_admin == Some(key.as_str())
                || credentials.iter().any(|(_, _, existing)| existing == &key)
            {
                return Err("duplicate administrator credential".into());
            }
            if callers.contains_key(&key) {
                return Err("administrator credential conflicts with caller credential".into());
            }
            credentials.push((id.clone(), spec.role, key));
        }
        let mcp_oauth = config
            .mcp_oauth
            .as_ref()
            .map(crate::mcp_oauth::OAuth::load)
            .transpose()?;
        Ok(Self {
            credentials,
            mcp_oauth,
        })
    }

    pub(crate) fn key_digest(&self, actor: &str) -> Option<crate::auth::IssuedKeyDigest> {
        self.credentials
            .iter()
            .find(|(id, _, _)| id == actor)
            .map(|(_, _, key)| crate::auth::secret_digest(key))
    }

    pub(crate) fn identify(&self, headers: &HeaderMap) -> Option<(&str, Role)> {
        let key = bearer(headers)?;
        self.credentials
            .iter()
            .find(|(_, _, expected)| expected == key)
            .map(|(id, role, _)| (id.as_str(), *role))
    }
}

pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    let mut auth = headers.get_all(header::AUTHORIZATION).iter();
    let value = auth.next()?.to_str().ok()?;
    if auth.next().is_some() {
        return None;
    }
    let (scheme, key) = value.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("bearer") && !key.is_empty()).then_some(key)
}

pub async fn console(State(g): State<Arc<Gateway>>, OriginalUri(uri): OriginalUri) -> Response {
    if g.management.is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let (content, kind) = match uri.path() {
        "/admin" | "/admin/" => (
            include_str!("admin_console/index.html"),
            "text/html; charset=utf-8",
        ),
        "/admin/console.css" => (
            include_str!("admin_console/console.css"),
            "text/css; charset=utf-8",
        ),
        "/admin/console.js" => (
            include_str!("admin_console/console.js"),
            "text/javascript; charset=utf-8",
        ),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    page_asset(content, kind)
}

pub(crate) fn page_asset(content: &'static str, kind: &'static str) -> Response {
    (
        [
            ("content-type", kind),
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
            ("referrer-policy", "no-referrer"),
            (
                "content-security-policy",
                "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; script-src-attr 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
            ),
        ],
        content,
    )
        .into_response()
}

pub(crate) fn response(id: &str, status: StatusCode, body: serde_json::Value) -> Response {
    let mut response = (status, Json(body)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(value) = id.parse() {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

pub(crate) fn error(id: &str, status: StatusCode, code: &'static str) -> Response {
    response(
        id,
        status,
        json!({"error":{"message":code,"type":if status.is_client_error(){"invalid_request_error"}else{"gateway_error"},"code":code,"param":null}}),
    )
}

pub(crate) fn audit(actor: &str, action: &'static str, result: &'static str, request_id: &str) {
    // Identity changes made with a static key are attributed to the service
    // credential; they never imply a member's recent sign-in.
    if action.starts_with("identity_") {
        let auth_method = if actor.starts_with("user:") {
            "site_session"
        } else {
            "operator_key"
        };
        tracing::info!(
            event = "admin_action",
            actor,
            action,
            result,
            request_id,
            auth_method
        );
    } else {
        tracing::info!(event = "admin_action", actor, action, result, request_id);
    }
}

impl WriteScope {
    /// Scopes a relay user's site role grants. Deployment jobs stay bound to
    /// an admin key; settings, configuration and extensions need the root role.
    fn for_site_role(self, role: SiteRole) -> bool {
        match self {
            Self::Deployment => false,
            Self::Settings | Self::Configuration | Self::Extensions => role == SiteRole::Root,
            _ => true,
        }
    }

    const ALL: [Self; 13] = [
        Self::Deployment,
        Self::Finance,
        Self::Identity,
        Self::IdentityTeams,
        Self::IdentityMembers,
        Self::IdentityKeys,
        Self::IdentityInvitations,
        Self::IdentityRoles,
        Self::IdentityRecovery,
        Self::Extensions,
        Self::Configuration,
        Self::Settings,
        Self::Users,
    ];
}

fn site_write_scopes(role: SiteRole) -> Vec<WriteScope> {
    WriteScope::ALL
        .into_iter()
        .filter(|scope| scope.for_site_role(role))
        .collect()
}

/// A relay user signed in to the console with a session cookie. Writes need
/// the configured origin and a sign-in within the last five minutes.
fn authenticate_session(
    session: &SessionAdmin,
    operator: bool,
    id: &str,
    action: &'static str,
) -> Result<(String, Role), Response> {
    let actor = session.actor.as_str();
    if operator || action == "extension_invoke" {
        if !session.same_origin {
            audit(actor, action, "forbidden", id);
            return Err(error(id, StatusCode::FORBIDDEN, "invalid_admin_origin"));
        }
        if !WriteScope::for_action(action).is_some_and(|scope| scope.for_site_role(session.role)) {
            audit(actor, action, "insufficient_scope", id);
            return Err(error(id, StatusCode::FORBIDDEN, "insufficient_admin_scope"));
        }
        if !session.recent {
            audit(actor, action, "forbidden", id);
            return Err(error(
                id,
                StatusCode::FORBIDDEN,
                "recent_authentication_required",
            ));
        }
    }
    Ok((session.actor.clone(), Role::Operator))
}

pub(crate) fn authenticate(
    g: &Gateway,
    headers: &HeaderMap,
    operator: bool,
    id: &str,
    action: &'static str,
) -> Result<(String, Role), Response> {
    if !headers.contains_key(header::AUTHORIZATION)
        && let Some(session) = crate::relay::admin_session::current()
    {
        return authenticate_session(&session, operator, id, action);
    }
    let Some((actor, role)) = g
        .management
        .as_ref()
        .and_then(|auth| auth.identify(headers))
    else {
        audit("unknown", action, "unauthorized", id);
        return Err(error(id, StatusCode::UNAUTHORIZED, "invalid_admin_key"));
    };
    if operator && role != Role::Operator {
        audit(actor, action, "forbidden", id);
        return Err(error(id, StatusCode::FORBIDDEN, "insufficient_admin_role"));
    }
    let constrained_action = operator || (role == Role::Operator && action == "extension_invoke");
    if constrained_action
        && g.config
            .management
            .as_ref()
            .and_then(|settings| settings.admins.get(actor))
            .is_none_or(|spec| !spec.allows_write(action))
    {
        audit(actor, action, "insufficient_scope", id);
        return Err(error(id, StatusCode::FORBIDDEN, "insufficient_admin_scope"));
    }
    Ok((actor.to_owned(), role))
}

fn state_error(id: &str, actor: &str, action: &'static str, err: AdminError) -> Response {
    let (status, code) = match err {
        AdminError::Invalid => (StatusCode::BAD_REQUEST, "invalid_config"),
        AdminError::Conflict => (StatusCode::CONFLICT, "revision_conflict"),
        AdminError::RestartRequired => (StatusCode::CONFLICT, "restart_required"),
        AdminError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "management_unavailable"),
        AdminError::CatalogCapacity => (
            StatusCode::SERVICE_UNAVAILABLE,
            "catalog_generation_capacity",
        ),
    };
    audit(actor, action, code, id);
    error(id, status, code)
}

#[derive(Serialize)]
struct ModelDiscovery<'a> {
    upstream: &'a str,
    account: &'a str,
    state: &'static str,
    sample_age_seconds: Option<u64>,
    discovered_only: Vec<&'a str>,
    configured_only: Vec<&'a str>,
}

fn model_discovery<'a>(
    config: &'a crate::config::Config,
    accounts: &'a [crate::routing::AccountStatus],
) -> Vec<ModelDiscovery<'a>> {
    let mut configured: BTreeMap<&str, BTreeSet<&str>> = config
        .upstreams
        .iter()
        .map(|(name, upstream)| {
            (
                name.as_str(),
                upstream.models.keys().map(String::as_str).collect(),
            )
        })
        .collect();
    for target in config.models.values().flatten() {
        configured
            .entry(&target.upstream)
            .or_default()
            .insert(&target.model);
    }
    accounts
        .iter()
        .map(|account| {
            let upstream = account.upstream.as_str();
            let interval = config.upstreams[upstream]
                .probe
                .as_ref()
                .map(|probe| probe.interval_secs);
            let recent_probe = matches!(
                account.probe,
                Some("healthy" | "exhausted" | "quota_unavailable")
            );
            let age = account.model_sample_age_seconds;
            let state = match (interval, age) {
                (None, _) => "disabled",
                (_, None) => "unobserved",
                (Some(interval), Some(age))
                    if recent_probe
                        && age <= interval.saturating_mul(2).saturating_add(10)
                        && account.state != "rejected" =>
                {
                    "fresh"
                }
                _ => "stale",
            };
            let mut discovery = ModelDiscovery {
                upstream,
                account: &account.account,
                state,
                sample_age_seconds: age,
                discovered_only: Vec::new(),
                configured_only: Vec::new(),
            };
            if age.is_some() {
                let seen: BTreeSet<&str> = account.models.iter().map(String::as_str).collect();
                let configured = &configured[upstream];
                discovery.discovered_only = seen.difference(configured).copied().collect();
                discovery.configured_only = configured.difference(&seen).copied().collect();
            }
            discovery
        })
        .collect()
}

pub async fn status(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, role) = match authenticate(&g, &headers, false, &id, "status") {
        Ok(v) => v,
        Err(e) => return e,
    };
    status_for(g, id, actor, role).await
}

pub(crate) async fn status_for(g: Arc<Gateway>, id: String, actor: String, role: Role) -> Response {
    let (catalog, live_generations, max_generations) = g.catalog_status();
    let worker = Arc::clone(&g);
    let revisions = match tokio::time::timeout(
        TIMEOUT,
        tokio::task::spawn_blocking(move || {
            worker
                .admin_state
                .as_ref()
                .ok_or(AdminError::Unavailable)?
                .status(worker.cluster.is_some())
        }),
    )
    .await
    {
        Ok(Ok(Ok(value))) => value,
        Ok(Ok(Err(err))) => return state_error(&id, &actor, "status", err),
        _ => return state_error(&id, &actor, "status", AdminError::Unavailable),
    };
    let models: Vec<_> = catalog.config.models.iter().map(|(alias, targets)| {
        let targets: Vec<_> = targets.iter().map(|target| json!({"upstream":target.upstream,"model":target.model,
            "profile":catalog.config.upstreams.get(&target.upstream).and_then(|u| u.models.get(&target.model))})).collect();
        json!({"alias":alias,"targets":targets})
    }).collect();
    let callers: Vec<_> = catalog
        .config
        .callers
        .iter()
        .map(|(id, caller)| json!({"id":id,"models":caller.models}))
        .collect();
    let accounts = g.routing.account_status();
    let routing_revision = &catalog.revision;
    let canaries: std::collections::BTreeMap<_, Vec<_>> = catalog
        .config
        .models
        .iter()
        .map(|(alias, targets)| {
            (
                alias.clone(),
                targets.iter().map(|target| target.canary.clone()).collect(),
            )
        })
        .collect();
    let discovery = model_discovery(&catalog.config, &accounts);
    let mut admin = json!({"id":actor,"role":role});
    if let Some(session) = crate::relay::admin_session::current()
        && session.actor == actor
    {
        admin["site_role"] = json!(session.role);
        admin["write_scopes"] = json!(site_write_scopes(session.role));
        admin["recent_authentication"] = json!(session.recent);
    } else if role == Role::Operator
        && let Some(scopes) = g
            .config
            .management
            .as_ref()
            .and_then(|settings| settings.admins.get(&actor))
            .and_then(|spec| spec.write_scopes.as_ref())
    {
        admin["write_scopes"] = json!(scopes);
    }
    audit(&actor, "status", "success", &id);
    let usage_store = g.usage.as_ref().map(|store| {
        let recovery = store.write_recovery();
        json!({"state": if recovery.is_some() {"recovering"} else {"ready"}, "write_recovery": recovery})
    });
    // Revisions this node has applied, to spot a node lagging behind others.
    let relay = g.relay.as_ref().map(|relay| {
        let (directory_revision, users) = relay.directory_status();
        json!({"settings_revision": relay.settings().revision, "directory_revision": directory_revision, "users": users})
    });
    response(
        &id,
        StatusCode::OK,
        json!({"usage_store":usage_store,"relay":relay,"revision":revisions.revision,"active_revision":revisions.active_revision,"routing_revision":routing_revision,"catalog_revision":routing_revision,"catalog_live_generations":live_generations,"catalog_max_generations":max_generations,"config_pending":revisions.pending,"file_cluster_revision":revisions.file_cluster_revision,"admin":admin,"models":models,"canaries":canaries,"callers":callers,"accounts":accounts,"model_discovery":discovery,"cluster_enabled":g.cluster.is_some(),"response_cache":g.response_cache.as_ref().map(|cache| cache.status()),"scheduler":g.routing.scheduler_status(),"websocket_lifecycle":crate::metrics::websocket_lifecycle_status()}),
    )
}

pub async fn cluster(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, "cluster") {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    cluster_for(g, id, actor).await
}

pub(crate) async fn cluster_for(g: Arc<Gateway>, id: String, actor: String) -> Response {
    match tokio::time::timeout(
        TIMEOUT,
        crate::cluster::Cluster::snapshot(g.distributed_traffic.as_deref()),
    )
    .await
    {
        Ok(Ok(snapshot)) => {
            audit(&actor, "cluster", "success", &id);
            response(&id, StatusCode::OK, json!(snapshot))
        }
        _ => state_error(&id, &actor, "cluster", AdminError::Unavailable),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DesiredRevisionInput {
    expected_generation: u64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    revision: Option<String>,
}

pub async fn desired_revision(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    use crate::distributed_traffic::{MAX_GENERATION, RevisionConflict, valid_revision};

    const ACTION: &str = "cluster_desired_revision";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let Some(shared) = &g.distributed_traffic else {
        audit(&actor, ACTION, "cluster_not_configured", &id);
        return error(&id, StatusCode::NOT_FOUND, "cluster_not_configured");
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let input = match tokio::time::timeout_at(deadline, to_bytes(req.into_body(), 4096)).await {
        Ok(Ok(bytes)) => serde_json::from_slice::<DesiredRevisionInput>(&bytes).ok(),
        _ => None,
    };
    let Some(input) = input.filter(|body| {
        body.expected_generation <= MAX_GENERATION
            && body.revision.as_deref().is_none_or(valid_revision)
    }) else {
        return state_error(&id, &actor, ACTION, AdminError::Invalid);
    };
    match tokio::time::timeout_at(
        deadline,
        shared.set_desired_revision(input.expected_generation, input.revision.as_deref()),
    )
    .await
    {
        Ok(Ok(value)) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(value))
        }
        Ok(Err(RevisionConflict::Stale)) => state_error(&id, &actor, ACTION, AdminError::Conflict),
        _ => state_error(&id, &actor, ACTION, AdminError::Unavailable),
    }
}

pub async fn metrics(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, "metrics") {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let cluster = match &g.distributed_traffic {
        Some(shared) => Some(
            tokio::time::timeout(
                Duration::from_secs(2),
                crate::cluster::Cluster::snapshot(Some(shared)),
            )
            .await
            .unwrap_or(Err(())),
        ),
        None => None,
    };
    let accounts = g.routing.account_status();
    audit(&actor, "metrics", "success", &id);
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
            (
                header::HeaderName::from_static("x-request-id"),
                id.parse().expect("generated UUID"),
            ),
        ],
        crate::metrics::render(&accounts, cluster),
    )
        .into_response()
}

struct UsageFilter {
    caller: String,
    request_id: Option<String>,
    limit: usize,
}
fn usage_filter(query: Option<&str>) -> Result<UsageFilter, ()> {
    let mut caller = None;
    let mut request_id = None;
    let mut limit = 100;
    let mut seen = HashSet::new();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        if !seen.insert(key.to_string()) {
            return Err(());
        }
        match key.as_ref() {
            "caller"
                if !value.is_empty()
                    && value.len() <= 256
                    && value.trim() == value
                    && !value.chars().any(char::is_control) =>
            {
                caller = Some(value.to_string())
            }
            "request_id" => {
                request_id = Some(uuid::Uuid::parse_str(&value).map_err(|_| ())?.to_string())
            }
            "limit" => {
                limit = value.parse().map_err(|_| ())?;
                if !(1..=1000).contains(&limit) {
                    return Err(());
                }
            }
            _ => return Err(()),
        }
    }
    Ok(UsageFilter {
        caller: caller.ok_or(())?,
        request_id,
        limit,
    })
}

pub async fn usage(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, &headers, false, &id, "usage") {
        Ok(v) => v,
        Err(e) => return e,
    };
    usage_for(g, id, actor, uri).await
}

pub async fn pending_usage(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let action = "pending_usage";
    let (actor, _) = match authenticate(&g, &headers, false, &id, action) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let Ok(filter) = usage_filter(uri.query()) else {
        audit(&actor, action, "invalid_query", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_usage_query");
    };
    let Some(store) = g.usage.as_ref().filter(|store| store.postgres_enabled()) else {
        return error(&id, StatusCode::NOT_FOUND, "pending_usage_not_found");
    };
    match tokio::time::timeout(
        TIMEOUT,
        store.pending_dispatches(&filter.caller, filter.request_id, filter.limit),
    )
    .await
    {
        Ok(Ok(rows)) => {
            audit(&actor, action, "success", &id);
            response(&id, StatusCode::OK, json!({"object":"list","data":rows}))
        }
        _ => state_error(&id, &actor, action, AdminError::Unavailable),
    }
}

pub(crate) async fn usage_for(
    g: Arc<Gateway>,
    id: String,
    actor: String,
    uri: axum::http::Uri,
) -> Response {
    let filter = match usage_filter(uri.query()) {
        Ok(v) => v,
        Err(_) => {
            audit(&actor, "usage", "invalid_query", &id);
            return error(&id, StatusCode::BAD_REQUEST, "invalid_usage_query");
        }
    };
    let Some(store) = &g.usage else {
        return state_error(&id, &actor, "usage", AdminError::Unavailable);
    };
    let rows = match tokio::time::timeout(
        TIMEOUT,
        store.query(&filter.caller, filter.request_id, None, None, filter.limit),
    )
    .await
    {
        Ok(Ok(rows)) => rows,
        _ => return state_error(&id, &actor, "usage", AdminError::Unavailable),
    };
    audit(&actor, "usage", "success", &id);
    response(&id, StatusCode::OK, json!({"object":"list","data":rows}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigInput {
    revision: String,
    toml: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RollbackInput {
    revision: String,
    #[serde(default)]
    allow_stage: bool,
}

fn valid_revision(revision: &str) -> bool {
    !revision.is_empty()
        && revision.len() <= 256
        && revision
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

async fn change(g: Arc<Gateway>, req: Request, action: &'static str) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, action) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let bytes = match tokio::time::timeout_at(deadline, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(bytes)) => bytes,
        _ => {
            audit(&actor, action, "invalid_body", &id);
            return error(&id, StatusCode::BAD_REQUEST, "invalid_management_body");
        }
    };
    let (revision, source, allow_stage) = if action == "rollback" {
        match serde_json::from_slice::<RollbackInput>(&bytes) {
            Ok(v) => (v.revision, None, v.allow_stage),
            Err(_) => {
                audit(&actor, action, "invalid_body", &id);
                return error(&id, StatusCode::BAD_REQUEST, "invalid_management_body");
            }
        }
    } else {
        match serde_json::from_slice::<ConfigInput>(&bytes) {
            Ok(v) => (v.revision, Some(v.toml), action == "stage"),
            Err(_) => {
                audit(&actor, action, "invalid_body", &id);
                return error(&id, StatusCode::BAD_REQUEST, "invalid_management_body");
            }
        }
    };
    if !valid_revision(&revision) {
        audit(&actor, action, "invalid_revision", &id);
        return error(&id, StatusCode::BAD_REQUEST, "invalid_revision");
    }
    let worker = Arc::clone(&g);
    let job = tokio::task::spawn_blocking(move || {
        let state = worker.admin_state.as_ref().ok_or(AdminError::Unavailable)?;
        match action {
            "preview" => state.preview(
                &worker,
                &revision,
                source.as_deref().ok_or(AdminError::Invalid)?,
            ),
            "apply" | "stage" => state.apply(
                &worker,
                &revision,
                source.as_deref().ok_or(AdminError::Invalid)?,
                allow_stage,
            ),
            "rollback" => state.rollback(&worker, &revision, allow_stage),
            _ => Err(AdminError::Invalid),
        }
    });
    match tokio::time::timeout_at(deadline, job).await {
        Ok(Ok(Ok(value))) => {
            audit(&actor, action, "success", &id);
            response(&id, StatusCode::OK, json!(value))
        }
        Ok(Ok(Err(err))) => state_error(&id, &actor, action, err),
        _ => state_error(&id, &actor, action, AdminError::Unavailable),
    }
}

pub async fn preview(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    change(g, req, "preview").await
}
pub async fn apply(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    change(g, req, "apply").await
}
pub async fn stage(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    change(g, req, "stage").await
}
pub async fn rollback(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    change(g, req, "rollback").await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_filter_requires_exactly_one_caller_and_caps_limit() {
        assert!(usage_filter(Some("caller=team&limit=5")).is_ok());
        for query in [
            "",
            "caller=team&caller=other",
            "caller=team&limit=9999",
            "caller=team&secret=x",
        ] {
            assert!(usage_filter(Some(query)).is_err());
        }
    }

    #[test]
    fn administrator_requires_an_available_key_source() {
        let config: ManagementConfig =
            toml::from_str("[admins.ops]\nrole='operator'\nkey_env='OPS_KEY'").unwrap();
        assert!(config.validate(&|key| key == "OPS_KEY").is_ok());
        assert!(config.validate(&|_| false).is_err());
    }
    #[test]
    fn selected_operator_scopes_only_admit_explicit_actions() {
        let spec: AdminSpec = toml::from_str(
            "role='operator'\nkey_env='KEY'\nwrite_scopes=['deployment','configuration']",
        )
        .unwrap();
        assert!(spec.allows_write("deployment_enqueue"));
        assert!(spec.allows_write("deployment_job_resolve"));
        assert!(spec.allows_write("preview"));
        assert!(!spec.allows_write("wallet_adjust"));
        assert!(!spec.allows_write("apply"));
        assert!(!spec.allows_write("stage"));
        assert!(!spec.allows_write("rollback"));
        assert!(!spec.allows_write("extension_invoke"));
        assert!(!spec.allows_write("future_operation"));
        let legacy: AdminSpec = toml::from_str("role='operator'\nkey_env='KEY'").unwrap();
        assert!(legacy.allows_write("apply"));
        assert!(legacy.allows_write("wallet_adjust"));
    }

    #[test]
    fn identity_scopes_refine_without_breaking_legacy_grants() {
        let spec = |scopes: &str| {
            toml::from_str::<AdminSpec>(&format!(
                "role='operator'\nkey_env='KEY'\nwrite_scopes={scopes}"
            ))
        };
        let actions = [
            "identity_team_create",
            "identity_team_revoke",
            "identity_member_create",
            "identity_member_revoke",
            "identity_key_bind",
            "identity_key_revoke",
            "identity_invitation_issue",
            "identity_team_role_set",
            "identity_recovery_issue",
        ];
        let umbrella = spec("['identity']").unwrap();
        let legacy: AdminSpec = toml::from_str("role='operator'\nkey_env='KEY'").unwrap();
        for action in actions {
            assert!(umbrella.allows_write(action), "{action}");
            assert!(legacy.allows_write(action), "{action}");
        }
        assert!(!umbrella.allows_write("wallet_adjust"));
        let recovery = spec("['identity_recovery']").unwrap();
        assert!(recovery.allows_write("identity_recovery_issue"));
        for action in &actions[..8] {
            assert!(!recovery.allows_write(action), "{action}");
        }
        let roles = spec("['identity_roles','identity_invitations']").unwrap();
        assert!(roles.allows_write("identity_team_role_set"));
        assert!(roles.allows_write("identity_invitation_issue"));
        assert!(!roles.allows_write("identity_member_create"));
        assert!(!roles.allows_write("identity_recovery_issue"));
        let read_only = spec("[]").unwrap();
        for action in actions {
            assert!(!read_only.allows_write(action), "{action}");
        }
        assert!(spec("['identity_everything']").is_err());
        let viewer: AdminSpec = toml::from_str("role='viewer'\nkey_env='KEY'").unwrap();
        assert!(!viewer.allows_write("identity_recovery_issue"));
    }
}
