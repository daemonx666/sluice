pub(crate) mod cache;
pub(crate) mod realtime;
pub(crate) mod responses_socket;

use crate::{
    audit::Audit,
    auth::Auth,
    bridge::{Bridge, BridgeStream},
    capabilities::{Protocol, Requirements},
    config::Config,
    distributed_traffic::{DistributedTraffic, SharedError, Ticket},
    gemini_cache, media_jobs,
    media_jobs_store::{JobClaim, JobError, JobState, JobStore},
    media_upload::{self, Upload, UploadError},
    prompt_cache::PromptCacheKey,
    protocol::Operation,
    response_context::{ResourceLease, ResponseContext, ResponseLocks, valid_public_id},
    response_store::{ResourceKind, ResponseStore, StoredResponse},
    routing::{Candidate, NoRoute, RouteRequest, Routing, Scope},
    routing_policy::SessionKey,
    stream,
    traffic::Limited,
};
use axum::{
    Json,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt as _;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    error::Error,
    sync::{Arc, Mutex, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, timeout, timeout_at};

const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_ATTEMPTS: usize = 4;
const TOTAL: Duration = Duration::from_secs(90);
const FIRST: Duration = Duration::from_secs(10);
const MEDIA_FIRST: Duration = Duration::from_secs(120);
const MEDIA_TOTAL: Duration = Duration::from_secs(180);
const MAX_IMAGE_REPLY_BYTES: usize = 32 * 1024 * 1024;

async fn identity_with_deadline<F>(
    deadline: Instant,
    future: F,
) -> Result<crate::traffic::Identity, ()>
where
    F: std::future::Future<Output = Result<crate::traffic::Identity, ()>>,
{
    timeout_at(deadline, future).await.map_err(|_| ())?
}

pub struct Gateway {
    pub(crate) config: Arc<Config>,
    catalog: Mutex<CatalogState>,
    pub(crate) catalog_publish_lock: Mutex<()>,
    pub(crate) auth: Auth,
    pub(crate) usage: Option<crate::usage_store::Store>,
    pub(crate) bill_feeds: crate::provider_bill_feeds::ProviderBillFeeds,
    pub(crate) budget_admin: Option<String>,
    pub(crate) management: Option<crate::admin_http::AdminAuth>,
    pub(crate) admin_state: Option<crate::admin_state::AdminState>,
    pub(crate) deployment_jobs: Option<crate::deployment_jobs::JobStore>,
    pricing: Option<Arc<crate::pricing::Pricing>>,
    response_store: Option<ResponseStore>,
    pub(crate) response_cache: Option<Arc<crate::response_cache::Cache>>,
    media_jobs: Option<JobStore>,
    artifact_downloader: Option<media_jobs::ArtifactDownloader>,
    gemini_cache: Option<ResponseStore>,
    response_locks: ResponseLocks,
    pub(crate) routing: Routing,
    pub(crate) distributed_traffic: Option<Arc<DistributedTraffic>>,
    pub(crate) cluster: Option<Arc<crate::cluster::Cluster>>,
    pub(crate) client: reqwest::Client,
    pub(crate) egress: Option<crate::egress::Policy>,
    pub(crate) business_mcp: Option<Arc<crate::business_mcp::Runtime>>,
    pub(crate) telemetry: Option<crate::telemetry::Exporter>,
    pub(crate) stripe: Option<crate::stripe::Stripe>,
    pub(crate) oidc: Option<crate::oidc::Oidc>,
    pub(crate) local_auth: Option<crate::local_auth::LocalAuth>,
    pub(crate) relay: Option<Arc<crate::relay::Relay>>,
    pub(crate) login_attempts: crate::oidc_http::LoginAttempts,
    pub(crate) realtime_cancel: tokio_util::sync::CancellationToken,
    pub(crate) realtime_tasks: tokio_util::task::TaskTracker,
}

const MAX_CATALOG_GENERATIONS: usize = 16;

pub(crate) struct CatalogSnapshot {
    pub config: Arc<Config>,
    pub revision: String,
}

struct CatalogState {
    active: Arc<CatalogSnapshot>,
    generations: Vec<Weak<CatalogSnapshot>>,
}

impl Gateway {
    pub(crate) fn catalog(&self) -> Arc<CatalogSnapshot> {
        Arc::clone(
            &self
                .catalog
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active,
        )
    }

    pub(crate) fn model_allowed(&self, caller: &str, alias: &str) -> bool {
        self.caller_allows_model(&self.catalog(), caller, alias)
    }

    pub(crate) fn catalog_status(&self) -> (Arc<CatalogSnapshot>, usize, usize) {
        let state = self.catalog.lock().unwrap_or_else(|e| e.into_inner());
        (
            Arc::clone(&state.active),
            state
                .generations
                .iter()
                .filter(|item| item.strong_count() > 0)
                .count(),
            MAX_CATALOG_GENERATIONS,
        )
    }

    pub(crate) fn prepare_catalog(
        &self,
        config: Config,
        revision: String,
    ) -> Result<Arc<CatalogSnapshot>, String> {
        self.routing.sweep_catalogs(None);
        let mut state = self.catalog.lock().unwrap_or_else(|e| e.into_inner());
        state
            .generations
            .retain(|generation| generation.strong_count() > 0);
        if state.active.revision == revision {
            return Ok(Arc::clone(&state.active));
        }
        if state.generations.len() >= MAX_CATALOG_GENERATIONS {
            tracing::warn!(
                event = "catalog_publish_rejected",
                reason = "catalog_generation_capacity"
            );
            return Err("catalog generation capacity reached".into());
        }
        Ok(Arc::new(CatalogSnapshot {
            config: Arc::new(config),
            revision,
        }))
    }

    pub(crate) fn publish_catalog(&self, snapshot: Arc<CatalogSnapshot>) {
        let mut state = self.catalog.lock().unwrap_or_else(|e| e.into_inner());
        if !Arc::ptr_eq(&state.active, &snapshot) {
            state.generations.push(Arc::downgrade(&snapshot));
        }
        state.active = snapshot;
        let live = state
            .generations
            .iter()
            .filter_map(Weak::upgrade)
            .map(|generation| generation.revision.clone())
            .collect::<HashSet<_>>();
        drop(state);
        self.routing.sweep_catalogs(Some(&live));
    }

    pub(crate) fn set_initial_catalog_revision(&self, revision: String) {
        let mut state = self.catalog.lock().unwrap_or_else(|e| e.into_inner());
        let initial = Arc::new(CatalogSnapshot {
            config: Arc::clone(&self.config),
            revision,
        });
        state.generations = vec![Arc::downgrade(&initial)];
        state.active = initial;
    }
}

impl Gateway {
    pub fn new(config: Config) -> Result<Self, Box<dyn Error>> {
        let config = Arc::new(config);
        let usage = config
            .usage
            .as_ref()
            .map(crate::usage_store::Store::open)
            .transpose()?;
        let deployment_jobs = config
            .deployment_jobs
            .as_ref()
            .map(|jobs| crate::deployment_jobs::JobStore::open(jobs, config.usage.as_ref()))
            .transpose()?;
        let relay = config
            .relay
            .as_ref()
            .map(crate::relay::Relay::load)
            .transpose()?
            .map(Arc::new);
        let auth = Auth::load(&config, usage.as_ref(), relay.clone())?;
        let pricing = config
            .usage
            .as_ref()
            .and_then(|cfg| cfg.pricing.clone())
            .map(Arc::new);
        let budget_admin = config
            .usage
            .as_ref()
            .and_then(|usage| usage.budget.as_ref())
            .and_then(|budget| budget.admin_key_env.as_deref())
            .map(std::env::var)
            .transpose()
            .map_err(|_| "missing budget administrator credential")?;
        if let Some(key) = &budget_admin {
            if key.is_empty() || !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
                return Err("invalid budget administrator credential".into());
            }
            if auth.contains_key(key) {
                return Err("budget administrator credential matches a caller credential".into());
            }
        }
        let management = config
            .management
            .as_ref()
            .map(|cfg| crate::admin_http::AdminAuth::load(cfg, &auth, budget_admin.as_deref()))
            .transpose()?;
        let open_response_store = |store: &crate::response_store::ResponseStoreConfig,
                                   kind: ResourceKind| {
            if store.shared_postgres {
                let usage = config
                    .usage
                    .as_ref()
                    .ok_or("shared resources require PostgreSQL usage")?;
                ResponseStore::open_postgres(store, usage, kind)
            } else {
                ResponseStore::open(store)
            }
        };
        let response_store = config
            .response_store
            .as_ref()
            .map(|store| open_response_store(store, ResourceKind::Responses))
            .transpose()?;
        let media_jobs = config
            .media_jobs
            .as_ref()
            .map(|store| {
                if store.shared_postgres {
                    let usage = config
                        .usage
                        .as_ref()
                        .ok_or("shared resources require PostgreSQL usage")?;
                    JobStore::open_postgres(store, usage)
                } else {
                    JobStore::open(store)
                }
            })
            .transpose()?;
        let artifact_downloader = config
            .media_jobs
            .as_ref()
            .and_then(|jobs| jobs.artifact_download.as_ref())
            .map(media_jobs::ArtifactDownloader::new)
            .transpose()?;
        let gemini_cache = config
            .gemini_cache
            .as_ref()
            .map(|store| open_response_store(store, ResourceKind::Gemini))
            .transpose()?;
        let distributed_traffic = config
            .distributed_traffic
            .as_ref()
            .map(DistributedTraffic::open)
            .transpose()?
            .map(Arc::new);
        let egress = config
            .egress
            .as_ref()
            .map(crate::egress::Policy::load)
            .transpose()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5));
        let (client, oauth_client) = if let Some(policy) = &egress {
            let oauth = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(15));
            (
                policy.http(client)?.build()?,
                Some(policy.http(oauth)?.build()?),
            )
        } else {
            (client.build()?, None)
        };
        let business_mcp = config
            .business_mcp
            .as_ref()
            .map(|settings| {
                crate::business_mcp::Runtime::load(settings, egress.as_ref()).map(Arc::new)
            })
            .transpose()?;
        let routing = Routing::with_oauth_client(&config, oauth_client)?;
        let stripe = config
            .stripe
            .as_ref()
            .map(crate::stripe::Stripe::load)
            .transpose()?;
        let oidc = config
            .oidc
            .as_ref()
            .map(crate::oidc::Oidc::load)
            .transpose()?;
        let local_auth = config
            .local_auth
            .as_ref()
            .map(crate::local_auth::LocalAuth::load)
            .transpose()?;
        let bill_feeds =
            crate::provider_bill_feeds::ProviderBillFeeds::load(&config.provider_bill_feeds)?;
        let response_cache = config
            .response_cache
            .clone()
            .map(crate::response_cache::Cache::new)
            .map(Arc::new);
        let initial_catalog = Arc::new(CatalogSnapshot {
            config: Arc::clone(&config),
            revision: String::new(),
        });
        Ok(Self {
            config,
            catalog: Mutex::new(CatalogState {
                active: Arc::clone(&initial_catalog),
                generations: vec![Arc::downgrade(&initial_catalog)],
            }),
            catalog_publish_lock: Mutex::new(()),
            auth,
            usage,
            bill_feeds,
            budget_admin,
            management,
            admin_state: None,
            deployment_jobs,
            pricing,
            response_store,
            response_cache,
            media_jobs,
            artifact_downloader,
            gemini_cache,
            response_locks: ResponseLocks::default(),
            routing,
            distributed_traffic,
            cluster: None,
            client,
            egress,
            business_mcp,
            telemetry: None,
            stripe,
            oidc,
            local_auth,
            relay,
            login_attempts: crate::oidc_http::LoginAttempts::default(),
            realtime_cancel: tokio_util::sync::CancellationToken::new(),
            realtime_tasks: tokio_util::task::TaskTracker::new(),
        })
    }
    pub(crate) async fn pricing_team(&self, caller: &str) -> Result<Option<String>, ()> {
        let Some(pricing) = &self.pricing else {
            return Ok(None);
        };
        if pricing.team_sales.is_empty() && pricing.team_upstream_sales.is_empty() {
            return Ok(None);
        }
        self.usage
            .as_ref()
            .ok_or(())?
            .identity_owner(caller)
            .await
            .map(|owner| owner.map(|owner| owner.team))
            .map_err(|_| ())
    }

    pub(crate) fn uses_shared_usage(&self) -> bool {
        self.config
            .usage
            .as_ref()
            .is_some_and(crate::usage_store::UsageConfig::shared_authority)
    }

    pub(crate) async fn claim_usage_authority(&self) -> Result<(), String> {
        if !self.uses_shared_usage() {
            return Ok(());
        }
        let fingerprint = self
            .usage
            .as_ref()
            .and_then(|store| store.authority_fingerprint())
            .ok_or("shared usage authority fingerprint unavailable")?;
        let shared = self
            .distributed_traffic
            .as_ref()
            .ok_or("shared usage authority requires Redis")?;
        match timeout(
            Duration::from_secs(5),
            shared.claim_shared_usage(fingerprint),
        )
        .await
        {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => Err("shared usage authority mismatch in Redis namespace".into()),
            _ => Err("shared usage authority unavailable".into()),
        }
    }

    pub(crate) async fn shared_usage_ready(&self) -> bool {
        if !self.uses_shared_usage() {
            return true;
        }
        let (Some(fingerprint), Some(shared)) = (
            self.usage
                .as_ref()
                .and_then(|store| store.authority_fingerprint()),
            self.distributed_traffic.as_ref(),
        ) else {
            return false;
        };
        let store = self
            .usage
            .as_ref()
            .expect("validated shared usage has store");
        let check = async {
            let (database, namespace) =
                tokio::join!(store.ready(), shared.verify_shared_usage(fingerprint));
            database && matches!(namespace, Ok(true))
        };
        matches!(timeout(Duration::from_secs(3), check).await, Ok(true))
    }

    pub(crate) fn permits_upstream(&self, url: &reqwest::Url) -> bool {
        self.egress
            .as_ref()
            .is_none_or(|policy| policy.check_url(url).is_ok())
    }

    async fn backoff(&self, candidate: &Candidate, scope: Scope, duration: Option<Duration>) {
        if !self.routing.backoff(candidate, scope, duration) {
            return;
        }
        let Some(shared) = &self.distributed_traffic else {
            return;
        };
        let operation = match duration {
            Some(duration) => {
                shared
                    .publish_cooldown(&candidate.upstream, &candidate.account, scope, duration)
                    .await
            }
            None => {
                shared
                    .invalidate_probe(&candidate.upstream, &candidate.account, scope)
                    .await
            }
        };
        if operation.is_err() {
            tracing::warn!(event="distributed_account_state_publish_failed", upstream=%candidate.upstream, account=%candidate.account);
        }
    }
}

fn tagged(mut response: Response, id: &str) -> Response {
    response
        .headers_mut()
        .insert("x-request-id", id.parse().expect("generated UUID"));
    response
}

pub(crate) fn reject(audit: &mut Audit, status: StatusCode, code: &'static str) -> Response {
    audit.finish(status.as_u16(), code);
    let kind = if status.is_client_error() {
        "invalid_request_error"
    } else {
        "gateway_error"
    };
    let body = Json(error_body(audit.protocol, status, code, kind));
    tagged((status, body).into_response(), &audit.id)
}

fn resource_result(mut audit: Audit, status: StatusCode, body: Value, outcome: &str) -> Response {
    audit.finish(status.as_u16(), outcome);
    let mut response = tagged((status, Json(body)).into_response(), &audit.id);
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

fn error_body(protocol: Protocol, status: StatusCode, code: &str, kind: &str) -> Value {
    use StatusCode as S;
    match protocol {
        Protocol::Messages => {
            let error_type = match status {
                S::UNAUTHORIZED => "authentication_error",
                S::FORBIDDEN => "permission_error",
                S::NOT_FOUND => "not_found_error",
                S::TOO_MANY_REQUESTS => "rate_limit_error",
                S::SERVICE_UNAVAILABLE => "overloaded_error",
                _ if status.is_client_error() => "invalid_request_error",
                _ => "api_error",
            };
            json!({"type":"error","error":{"type":error_type,"message":code}})
        }
        Protocol::Gemini => {
            let status_name = match status {
                S::UNAUTHORIZED => "UNAUTHENTICATED",
                S::FORBIDDEN => "PERMISSION_DENIED",
                S::NOT_FOUND => "NOT_FOUND",
                S::TOO_MANY_REQUESTS => "RESOURCE_EXHAUSTED",
                S::SERVICE_UNAVAILABLE => "UNAVAILABLE",
                S::GATEWAY_TIMEOUT => "DEADLINE_EXCEEDED",
                S::CONFLICT => "FAILED_PRECONDITION",
                _ if status.is_client_error() => "INVALID_ARGUMENT",
                _ => "INTERNAL",
            };
            json!({"error":{"code":status.as_u16(),"message":code,"status":status_name}})
        }
        _ => json!({"error":{"message":code,"type":kind,"code":code,"param":null}}),
    }
}

fn traffic_rejection(audit: &mut Audit, limit: Limited) -> Response {
    tracing::info!(event="traffic_rejected", request_id=%audit.id, caller=%audit.caller, alias=%audit.alias,
        scope=limit.scope, kind=limit.kind, attempts=audit.attempts, retry_after=limit.retry_after);
    if audit.attempts > 0 {
        // A previously admitted attempt already failed. Do not label that whole request
        // as a locally rejected request, or encourage a client to replay it as one.
        return reject(
            audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "no_available_upstream",
        );
    }
    let code = limit.code();
    audit.finish(429, code);
    let mut body = error_body(
        audit.protocol,
        StatusCode::TOO_MANY_REQUESTS,
        code,
        "rate_limit_error",
    );
    body["error"]["scope"] = json!(limit.scope);
    body["error"]["kind"] = json!(limit.kind);
    let error = Json(body);
    let mut response = tagged(
        (StatusCode::TOO_MANY_REQUESTS, error).into_response(),
        &audit.id,
    );
    if let Some(seconds) = limit.retry_after {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, seconds.into());
    }
    response
}

pub async fn models(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let catalog = g.catalog();
    let mut audit = Audit::with_headers(&headers);
    audit.route_revision.clone_from(&catalog.revision);
    let Some(name) = g.auth.identify(&headers).await else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let name = name.as_str();
    audit.caller = name.to_owned();
    let Some(allowed) = g.caller_models(&catalog, name) else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let rows: Vec<_> = allowed
        .iter()
        .map(|alias| {
            let mut model = json!({"id":alias,"object":"model","created":0,"owned_by":"sluice"});
            let mut profiles = Vec::new();
            for target in &catalog.config.models[alias] {
                if let Some(profile) = catalog.config.upstreams[&target.upstream]
                    .models
                    .get(&target.model)
                    && !profiles.contains(&profile)
                {
                    profiles.push(profile);
                }
            }
            if !profiles.is_empty() {
                model["sluice"] = json!({"upstream_profiles":profiles});
            }
            model
        })
        .collect();
    audit.finish(200, "models_list");
    tagged(
        Json(json!({"object":"list","data":rows})).into_response(),
        &audit.id,
    )
}

pub async fn chat(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Chat, None).await
}

pub async fn moderations(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Moderations, None).await
}

fn default_moderation_model<'a>(config: &Config, allowed: &'a [String]) -> Option<&'a str> {
    const DEFAULT: &str = "omni-moderation-latest";
    let eligible = allowed.iter().filter(|alias| {
        config
            .models
            .get(*alias)
            .into_iter()
            .flatten()
            .any(|target| {
                config.upstreams[&target.upstream]
                    .models
                    .get(&target.model)
                    .is_some_and(|profile| profile.protocols.contains(&Protocol::Moderations))
            })
    });
    if let Some(alias) = eligible.clone().find(|alias| alias.as_str() == DEFAULT) {
        return Some(alias);
    }
    let mut eligible = eligible;
    let only = eligible.next()?;
    eligible.next().is_none().then_some(only.as_str())
}

pub async fn embeddings(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Embeddings, None).await
}

pub async fn rerank(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Rerank, None).await
}

pub async fn image_generate(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::ImageGenerate, None).await
}

pub async fn image_edit(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::ImageEdit, None).await
}

pub async fn transcribe(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Transcribe, None).await
}

pub async fn translate_audio(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::TranslateAudio, None).await
}

pub async fn speech(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Speech, None).await
}

pub async fn job_create(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::JobCreate, None).await
}

pub async fn job_get(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::JobGet, Some(&id)).await
}

pub async fn job_delete(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::JobDelete, Some(&id)).await
}

pub async fn job_content(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::JobContent, Some(&id)).await
}

pub async fn job_retain(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::JobRetain, Some(&id)).await
}

pub async fn job_artifact(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::JobArtifact, Some(&id)).await
}

pub async fn responses(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Responses, None).await
}

pub async fn responses_count(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::ResponsesCount, None).await
}

pub async fn response_get(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::ResponsesGet, Some(&id)).await
}

pub async fn response_delete(
    State(g): State<Arc<Gateway>>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::ResponsesDelete, Some(&id)).await
}

pub async fn messages(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::Messages, None).await
}

pub async fn messages_count(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::MessagesCount, None).await
}

pub async fn system_one(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::SystemOne, None).await
}

pub async fn bedrock_converse(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::BedrockConverse, None).await
}

pub async fn bedrock_converse_stream(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::BedrockConverseStream, None).await
}

pub async fn bedrock_invoke(
    State(g): State<Arc<Gateway>>,
    Path(model): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::BedrockInvoke, Some(&model)).await
}

pub async fn bedrock_invoke_stream(
    State(g): State<Arc<Gateway>>,
    Path(model): Path<String>,
    req: Request,
) -> Response {
    forward(&g, req, Operation::BedrockInvokeStream, Some(&model)).await
}

pub async fn bedrock_count_tokens(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    forward(&g, req, Operation::BedrockCountTokens, None).await
}

pub async fn gemini(
    State(g): State<Arc<Gateway>>,
    Path(action): Path<String>,
    req: Request,
) -> Response {
    let Some((alias, operation)) = Operation::parse_model_action(&action) else {
        let mut audit = Audit::with_headers(req.headers());
        audit.route_revision = g.routing.current_revision();
        return reject(&mut audit, StatusCode::NOT_FOUND, "unknown_model_operation");
    };
    forward(&g, req, operation, Some(alias)).await
}

async fn forward(
    g: &Gateway,
    req: Request,
    operation: Operation,
    path_model: Option<&str>,
) -> Response {
    let mut catalog = g.catalog();
    let mut audit = Audit::with_headers(req.headers());
    audit.route_revision.clone_from(&catalog.revision);
    audit.catalog = Some(Arc::clone(&catalog));
    audit.protocol = operation.protocol();
    let (first_timeout, total_timeout) =
        if operation == Operation::ImageGenerate || operation.is_upload() {
            (MEDIA_FIRST, MEDIA_TOTAL)
        } else {
            (FIRST, TOTAL)
        };
    let deadline = Instant::now() + total_timeout;
    let key_header = match operation.protocol() {
        Protocol::Messages => Some("x-api-key"),
        Protocol::Gemini => Some("x-goog-api-key"),
        _ => None,
    };
    let Some(name) = g.auth.identify_with_header(req.headers(), key_header).await else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let name = name.as_str();
    let dispatch = g
        .auth
        .dispatcher(g.auth.issued_key_digest(req.headers(), key_header));
    {
        audit.admission.identity = match identity_with_deadline(
            deadline,
            g.auth.traffic_identity(name, dispatch.digest()),
        )
        .await
        {
            Ok(identity) => identity,
            Err(()) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "identity_unavailable",
                );
            }
        };
    }
    let anthropic_headers = (key_header == Some("x-api-key")).then(|| {
        (
            req.headers().get("anthropic-version").cloned(),
            req.headers()
                .get_all("anthropic-beta")
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
        )
    });
    audit.caller = name.to_owned();
    let session_id = match session_id(req.headers()) {
        Ok(value) => value.map(str::to_owned),
        Err(()) => return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_session_id"),
    };
    let has_grok_header = req.headers().contains_key("x-grok-conv-id");
    let header_cache_key = PromptCacheKey::from_grok_header(operation, req.headers());
    if operation == Operation::JobContent && g.artifact_downloader.is_none() {
        return reject(
            &mut audit,
            StatusCode::NOT_FOUND,
            "job_artifact_download_disabled",
        );
    }
    if operation == Operation::JobRetain
        && g.artifact_downloader
            .as_ref()
            .and_then(|downloader| downloader.vault.as_ref())
            .is_none()
    {
        return reject(
            &mut audit,
            StatusCode::NOT_FOUND,
            "job_artifact_retention_disabled",
        );
    }
    let job_store = if operation.is_job() {
        match &g.media_jobs {
            Some(store) => Some(store),
            None if operation.is_job_resource() => {
                return reject(&mut audit, StatusCode::NOT_FOUND, "job_not_found");
            }
            None => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "media_jobs_unavailable",
                );
            }
        }
    } else {
        None
    };
    let idempotency = if operation == Operation::JobCreate {
        match media_jobs::idempotency_key(req.headers()) {
            Ok(key) => key,
            Err(()) => {
                return reject(
                    &mut audit,
                    StatusCode::BAD_REQUEST,
                    "invalid_idempotency_key",
                );
            }
        }
    } else {
        None
    };
    let resource = operation.is_cache_resource()
        || operation.is_job_resource()
        || matches!(
            operation,
            Operation::ResponsesGet | Operation::ResponsesDelete
        );
    let query = req.uri().query().map(str::to_owned);
    if resource && query.is_some() && operation != Operation::GeminiCacheUpdate {
        return reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "unsupported_resource_query",
        );
    }
    let mut upload = None;
    let mut input = if resource && operation != Operation::GeminiCacheUpdate {
        json!({})
    } else if operation.is_upload() {
        match timeout_at(deadline, Upload::parse(req, operation)).await {
            Ok(Ok((metadata, parsed))) => {
                upload = Some(parsed);
                metadata
            }
            Ok(Err(UploadError::Invalid)) => {
                return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_media_upload");
            }
            Ok(Err(UploadError::TooLarge)) => {
                return reject(
                    &mut audit,
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "media_upload_too_large",
                );
            }
            Err(_) => return reject(&mut audit, StatusCode::REQUEST_TIMEOUT, "request_timeout"),
        }
    } else {
        let body = match timeout_at(deadline, to_bytes(req.into_body(), MAX_REQUEST_BYTES)).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => {
                return reject(
                    &mut audit,
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_request_body",
                );
            }
            Err(_) => return reject(&mut audit, StatusCode::REQUEST_TIMEOUT, "request_timeout"),
        };
        match serde_json::from_slice::<Value>(&body) {
            Ok(value) if value.is_object() => value,
            _ => return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_json"),
        }
    };
    let cache_ref = match gemini_cache::reference(operation, &mut input) {
        Ok(reference) => reference,
        Err(()) => {
            return reject(
                &mut audit,
                StatusCode::BAD_REQUEST,
                "invalid_cached_content",
            );
        }
    };
    let previous_id = if resource {
        path_model
    } else if operation.protocol() == Protocol::Responses {
        match input.get("previous_response_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) => Some(id.as_str()),
            _ => {
                return reject(
                    &mut audit,
                    StatusCode::BAD_REQUEST,
                    "invalid_previous_response_id",
                );
            }
        }
    } else {
        None
    };
    let mut lease = None;
    let mut stored_job_provider = None;
    let cache_store = g.gemini_cache.as_ref();
    if operation == Operation::GeminiCacheCreate && cache_store.is_none() {
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "cache_store_unavailable",
        );
    }
    let cache_name = if operation.is_cache_resource() {
        path_model
    } else {
        cache_ref.as_ref().map(|reference| reference.name.as_str())
    };
    let cached = if let Some(id) = cache_name {
        let Some(store) = cache_store else {
            return reject(
                &mut audit,
                StatusCode::BAD_REQUEST,
                "unsupported_managed_context",
            );
        };
        if !gemini_cache::valid_public_name(id) {
            return reject(
                &mut audit,
                StatusCode::NOT_FOUND,
                "cached_content_not_found",
            );
        }
        lease = match timeout_at(
            deadline,
            g.response_locks.acquire(
                name,
                id,
                g.distributed_traffic
                    .as_deref()
                    .filter(|_| store.is_shared()),
            ),
        )
        .await
        {
            Ok(Ok(lease)) => Some(lease),
            Ok(Err(())) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "resource_lease_unavailable",
                );
            }
            Err(_) => return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "cache_busy"),
        };
        match timeout_at(deadline, store.lookup(name, id)).await {
            Ok(Ok(Some(record))) => Some(record),
            Ok(Ok(None)) => {
                return reject(
                    &mut audit,
                    StatusCode::NOT_FOUND,
                    "cached_content_not_found",
                );
            }
            _ => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "cache_store_unavailable",
                );
            }
        }
    } else {
        None
    };
    let previous = if operation.is_cache_resource() {
        cached.clone()
    } else if operation.is_job_resource() {
        let Some(id) = path_model.filter(|id| media_jobs::valid_public_id(id)) else {
            return reject(&mut audit, StatusCode::NOT_FOUND, "job_not_found");
        };
        let store = job_store.expect("enabled media jobs");
        lease = match timeout_at(
            deadline,
            g.response_locks.acquire(
                name,
                id,
                g.distributed_traffic
                    .as_deref()
                    .filter(|_| store.is_shared()),
            ),
        )
        .await
        {
            Ok(Ok(lease)) => Some(lease),
            Ok(Err(())) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "resource_lease_unavailable",
                );
            }
            Err(_) => return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "job_busy"),
        };
        let record = match timeout_at(deadline, store.lookup(name, id)).await {
            Ok(Ok(Some(record))) => record,
            Ok(Ok(None)) => return reject(&mut audit, StatusCode::NOT_FOUND, "job_not_found"),
            _ => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "media_jobs_unavailable",
                );
            }
        };
        if !g.caller_allows_model(&catalog, name, &record.binding.alias) {
            return reject(&mut audit, StatusCode::NOT_FOUND, "job_not_found");
        }
        audit.alias.clone_from(&record.binding.alias);
        if record.provider == media_jobs::VideoProvider::Grok && operation == Operation::JobDelete {
            return reject(
                &mut audit,
                StatusCode::NOT_IMPLEMENTED,
                "job_provider_cancel_unsupported",
            );
        }
        if record.state != JobState::Assigned {
            return if operation == Operation::JobGet {
                resource_result(
                    audit,
                    StatusCode::OK,
                    media_jobs::local_status(&record),
                    "job_local_status",
                )
            } else {
                reject(&mut audit, StatusCode::CONFLICT, "job_not_assigned")
            };
        }
        stored_job_provider = Some(record.provider);
        Some(record.binding)
    } else if let Some(id) = previous_id {
        let Some(store) = g.response_store.as_ref().filter(|_| valid_public_id(id)) else {
            let (status, code) = if resource || g.response_store.is_some() {
                (StatusCode::NOT_FOUND, "response_not_found")
            } else {
                (StatusCode::BAD_REQUEST, "unsupported_managed_context")
            };
            return reject(&mut audit, status, code);
        };
        lease = match timeout_at(
            deadline,
            g.response_locks.acquire(
                name,
                id,
                g.distributed_traffic
                    .as_deref()
                    .filter(|_| store.is_shared()),
            ),
        )
        .await
        {
            Ok(Ok(lease)) => Some(lease),
            Ok(Err(())) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "resource_lease_unavailable",
                );
            }
            Err(_) => {
                return reject(
                    &mut audit,
                    StatusCode::GATEWAY_TIMEOUT,
                    "response_context_busy",
                );
            }
        };
        match store.lookup(name, id).await {
            Ok(Some(record)) => Some(record),
            Ok(None) => return reject(&mut audit, StatusCode::NOT_FOUND, "response_not_found"),
            Err(_) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "response_store_unavailable",
                );
            }
        }
    } else {
        None
    };
    let allowed_models = if operation == Operation::Moderations {
        g.caller_models(&catalog, name).unwrap_or_default()
    } else {
        Vec::new()
    };
    let Some(alias) = (if resource {
        previous.as_ref().map(|record| record.alias.as_str())
    } else if operation == Operation::GeminiCacheCreate {
        input["model"]
            .as_str()
            .and_then(|model| model.strip_prefix("models/"))
    } else if operation == Operation::Moderations && input.get("model").is_none_or(Value::is_null) {
        default_moderation_model(&catalog.config, &allowed_models)
    } else {
        path_model.or_else(|| input["model"].as_str())
    }) else {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "model_required");
    };
    if !g.caller_allows_model(&catalog, name, alias) {
        return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
    }
    if previous
        .as_ref()
        .is_some_and(|record| record.alias != alias)
    {
        return reject(&mut audit, StatusCode::NOT_FOUND, "response_not_found");
    }
    if cached.as_ref().is_some_and(|record| record.alias != alias) {
        return reject(
            &mut audit,
            StatusCode::NOT_FOUND,
            "cached_content_not_found",
        );
    }
    let alias = alias.to_owned();
    audit.alias = alias.clone();
    let session = session_id
        .as_deref()
        .map(|id| SessionKey::new(name, &alias, id));
    if let Some(key) = &session {
        match g.routing.session_catalog(key) {
            Ok(Some(bound)) => catalog = bound,
            Ok(None) => {}
            Err(()) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "session_capacity",
                );
            }
        }
    }
    audit.route_revision.clone_from(&catalog.revision);
    audit.catalog = Some(Arc::clone(&catalog));
    let Some(streaming) = operation.streaming(&input) else {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_stream_flag");
    };
    let transcript_type = if operation.is_audio_upload() {
        media_upload::transcript_content_type(&input)
    } else {
        None
    };
    if !operation.valid_request(&input) {
        return reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "invalid_operation_input",
        );
    }
    if let Some(policy) = g.config.chat_request_policy.get(&alias)
        && policy.applies_to(operation)
    {
        use crate::chat_request_policy::Rejection;
        let chat = operation == Operation::Chat;
        let redacted = match policy.apply(operation, &mut input) {
            Ok(count) => count,
            Err(rejection) => {
                let (status, reason) = match (rejection, chat) {
                    (Rejection::Invalid, true) => {
                        (StatusCode::BAD_REQUEST, "invalid_chat_policy_input")
                    }
                    (Rejection::Invalid, false) => {
                        (StatusCode::BAD_REQUEST, "invalid_request_policy_input")
                    }
                    (Rejection::TooLarge, true) => {
                        (StatusCode::PAYLOAD_TOO_LARGE, "chat_policy_text_too_large")
                    }
                    (Rejection::TooLarge, false) => (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "request_policy_text_too_large",
                    ),
                    (Rejection::Blocked, true) => (StatusCode::FORBIDDEN, "chat_policy_blocked"),
                    (Rejection::Blocked, false) => {
                        (StatusCode::FORBIDDEN, "request_policy_blocked")
                    }
                };
                return reject(&mut audit, status, reason);
            }
        };
        if redacted > 0 {
            let event = if chat {
                "chat_policy_redacted"
            } else {
                "request_policy_redacted"
            };
            tracing::info!(event, request_id = %audit.id, caller = %audit.caller, alias = %audit.alias,
                protocol = operation.protocol().name(), redacted);
        }
    }
    let exact_request = if session_id.is_none()
        && !has_grok_header
        && cache_ref.is_none()
        && anthropic_headers
            .as_ref()
            .is_none_or(|(_, beta)| beta.is_empty())
        && g.response_cache
            .as_ref()
            .is_some_and(|cache| cache.enabled(name))
        && crate::response_cache::protocol::eligible_request(operation, &input)
    {
        crate::response_cache::Cache::request_hash(&input)
    } else {
        None
    };
    let cache_update_mask = if operation == Operation::GeminiCacheUpdate {
        let Some(mask) = gemini_cache::update_mask(query.as_deref(), &input) else {
            return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_cache_query");
        };
        Some(mask)
    } else {
        None
    };
    if operation.external_context(&input) {
        return reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "unsupported_managed_context",
        );
    }
    if operation == Operation::Responses
        && input
            .get("store")
            .is_some_and(|v| !v.is_boolean() && !v.is_null())
    {
        return reject(&mut audit, StatusCode::BAD_REQUEST, "invalid_store_flag");
    }
    let job_digest = if operation == Operation::JobCreate {
        let hash = media_jobs::digest(&input);
        if let Some(key) = idempotency.as_deref() {
            let store = job_store.expect("enabled media jobs");
            match timeout_at(deadline, store.find(name, key)).await {
                Ok(Ok(Some(record))) if record.digest == hash => {
                    return resource_result(
                        audit,
                        StatusCode::ACCEPTED,
                        media_jobs::local_status(&record),
                        "job_idempotent_reuse",
                    );
                }
                Ok(Ok(Some(_))) => {
                    return reject(&mut audit, StatusCode::CONFLICT, "idempotency_conflict");
                }
                Ok(Ok(None)) => {}
                _ => {
                    return reject(
                        &mut audit,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "media_jobs_unavailable",
                    );
                }
            }
        }
        Some(hash)
    } else {
        None
    };
    let writable_store =
        if operation == Operation::Responses && input.get("store") == Some(&Value::Bool(true)) {
            g.response_store.clone()
        } else {
            None
        };
    let system_answers = (operation == Operation::SystemOne)
        .then(|| crate::system_one::ExpectedAnswers::from_request(&input));
    let mut context = ResponseContext::new(previous, writable_store);
    context.lease = lease;
    let cache_key =
        PromptCacheKey::take(operation, &mut input).and_then(|body_key| match body_key {
            Some(key) => Ok(Some(key)),
            None => header_cache_key,
        });
    let prompt_cache_key = match cache_key {
        Ok(key) => key,
        Err(()) => {
            return reject(
                &mut audit,
                StatusCode::BAD_REQUEST,
                "invalid_prompt_cache_key",
            );
        }
    };
    let resource_requirements = if operation.is_cache() {
        json!({"contents":[]})
    } else {
        json!({"input":[]})
    };
    let cache_requirements =
        (operation == Operation::GeminiCacheCreate && input.get("contents").is_none()).then(|| {
            let mut body = input.clone();
            body["contents"] = json!([]);
            body
        });
    let requirements_body = if resource {
        &resource_requirements
    } else if operation == Operation::BedrockCountTokens {
        input
            .pointer("/input/converse")
            .expect("validated Bedrock conversation")
    } else if operation == Operation::GeminiCount {
        input
            .get("generateContentRequest")
            .or_else(|| input.get("generate_content_request"))
            .unwrap_or(&input)
    } else {
        cache_requirements.as_ref().unwrap_or(&input)
    };
    let mut bridges = BTreeMap::new();
    let mut prepared = BTreeSet::new();
    if context.previous.is_none() {
        for target in &catalog.config.models[&alias] {
            if target.convert_from != Some(operation.protocol()) {
                continue;
            }
            let destination = target.conversion_destination();
            if let Some(destination) = destination
                && prepared.insert(destination)
                && let Some(bridge) =
                    Bridge::public_request(operation, destination, &input, &alias, streaming)
            {
                bridges.insert(destination, bridge);
            }
        }
    }
    let converted_requirements = bridges
        .iter()
        .map(|(&protocol, bridge)| {
            (
                protocol,
                Requirements::native(protocol, &bridge.body, streaming),
            )
        })
        .collect();
    let route = RouteRequest {
        config: &catalog.config,
        catalog: Some(&catalog),
        alias: &alias,
        caller: name,
        pinned: context.previous.as_ref().or(cached.as_ref()),
        converted_requirements,
        requirements: Requirements::native(operation.protocol(), requirements_body, streaming),
        session,
    };
    if let Some(store) = &g.usage {
        match timeout_at(deadline, store.reserve()).await {
            Ok(Ok(permit)) => {
                audit.reserve_usage(permit);
                if operation.is_billable()
                    && !matches!(operation, Operation::ImageGenerate | Operation::Speech)
                    && !operation.is_upload()
                    && !operation.is_job()
                    && !operation.is_cache()
                {
                    let team = match timeout_at(deadline, g.pricing_team(name)).await {
                        Ok(Ok(team)) => team,
                        _ => {
                            return reject(
                                &mut audit,
                                StatusCode::SERVICE_UNAVAILABLE,
                                "pricing_scope_unavailable",
                            );
                        }
                    };
                    audit.enable_pricing(g.pricing.clone(), team);
                }
            }
            _ => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "usage_store_unavailable",
                );
            }
        }
    }
    let mut reserved_budget = false;
    let mut tried = HashSet::new();
    while tried.len() < MAX_ATTEMPTS {
        if Instant::now() >= deadline {
            return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "gateway_timeout");
        }
        let mut candidate = match next_candidate(g, &route, &tried, &mut audit, deadline).await {
            Ok(candidate) => candidate,
            Err(response) => return *response,
        };
        if matches!(operation, Operation::JobContent | Operation::JobRetain)
            && let Some(downloader) = &g.artifact_downloader
            && let Some(vault) = &downloader.vault
            && let Some(binding) = &context.previous
        {
            if context.lease.as_ref().is_some_and(|lease| !lease.live()) {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "resource_lease_unavailable",
                );
            }
            match vault
                .lookup(
                    &binding.public_id,
                    downloader.max_bytes,
                    deadline,
                    operation == Operation::JobContent,
                )
                .await
            {
                Ok(Some(artifact)) => {
                    if !dispatch.allows(name).await {
                        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
                    }
                    if !g.model_allowed(name, &alias) {
                        return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
                    }
                    if let Err((status, reason)) =
                        crate::media_artifacts::s3::confirm_lease(context.lease.as_ref(), deadline)
                            .await
                    {
                        return reject(&mut audit, status, reason);
                    }
                    if !g.model_allowed(name, &alias) {
                        return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
                    }
                    return retained_result(
                        artifact,
                        operation,
                        &binding.public_id,
                        audit,
                        deadline,
                        context.lease.take(),
                    )
                    .await;
                }
                Ok(None) => {}
                Err((status, reason)) => return reject(&mut audit, status, reason),
            }
        }
        if !reserved_budget && operation.is_billable() {
            if let Err(response) = reserve_caller_budget(g, &mut audit, deadline).await {
                return *response;
            }
            reserved_budget = true;
        }
        let exact_key = exact_request
            .as_ref()
            .filter(|_| candidate.converted.is_none() && tried.is_empty())
            .map(|body| {
                let identity = &audit.admission.identity;
                let scope = serde_json::to_vec(&(&identity.key, &identity.team, &identity.member))
                    .expect("identity scope serializes");
                crate::response_cache::Cache::key(&[
                    name.as_bytes(),
                    &scope,
                    alias.as_bytes(),
                    operation.protocol().name().as_bytes(),
                    if streaming { b"sse" } else { b"json" },
                    anthropic_headers
                        .as_ref()
                        .and_then(|(version, _)| version.as_ref())
                        .map_or(&[][..], |value| value.as_bytes()),
                    body,
                    query.as_deref().unwrap_or("").as_bytes(),
                    candidate.upstream.as_bytes(),
                    candidate.account.as_bytes(),
                    &candidate.epoch.to_be_bytes(),
                    candidate.model.as_bytes(),
                    candidate.revision.as_bytes(),
                ])
            });
        if streaming
            && let (Some(cache), Some(key)) = (&g.response_cache, &exact_key)
            && let Some(data) = cache.get_stream_guarded(key)
            && let Some(logical) = stream::cached_stream_usage(&data, operation, &alias)
        {
            if !dispatch.allows(name).await {
                return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
            }
            if g.model_allowed(name, &alias) && g.routing.dispatchable(&candidate) {
                audit.upstream.clone_from(&candidate.upstream);
                audit.account.clone_from(&candidate.account);
                audit.model.clone_from(&candidate.model);
                audit.route_revision.clone_from(&candidate.revision);
                audit.usage(&logical);
                audit.response_cache_hit();
                candidate.scheduler_guard.take();
                audit.first_byte();
                audit.require_durable_usage();
                let replay_admissions = audit.take_replay_admissions();
                if audit
                    .finish_durable(200, "response_cache_hit")
                    .await
                    .is_err()
                {
                    return reject(
                        &mut audit,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "usage_commit_unavailable",
                    );
                }
                cache.served();
                let body = stream::replay_cached_stream(stream::CachedReplay {
                    data,
                    operation,
                    alias: alias.clone(),
                    request_id: audit.id.clone(),
                    logical,
                    deadline,
                    admissions: replay_admissions,
                });
                let mut response = tagged(
                    (
                        [
                            (header::CONTENT_TYPE, "text/event-stream"),
                            (header::CACHE_CONTROL, "no-cache"),
                        ],
                        body,
                    )
                        .into_response(),
                    &audit.id,
                );
                response.headers_mut().insert(
                    "x-sluice-response-cache",
                    header::HeaderValue::from_static("hit"),
                );
                return response;
            }
        }
        if !streaming
            && let (Some(cache), Some(key)) = (&g.response_cache, &exact_key)
            && let Some(mut value) = cache.get_guarded(key)
        {
            if !dispatch.allows(name).await {
                return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
            }
            if g.model_allowed(name, &alias) && g.routing.dispatchable(&candidate) {
                crate::response_cache::protocol::refresh_json(operation, &mut value, &audit.id);
                if operation == Operation::Chat {
                    value["created"] = json!(
                        SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map_or(0, |v| v.as_secs())
                    );
                }
                audit.upstream.clone_from(&candidate.upstream);
                audit.account.clone_from(&candidate.account);
                audit.model.clone_from(&candidate.model);
                audit.route_revision.clone_from(&candidate.revision);
                if let Some(usage) = operation.usage(&value) {
                    audit.usage(&usage);
                }
                audit.response_cache_hit();
                candidate.scheduler_guard.take();
                audit.first_byte();
                audit.require_durable_usage();
                let replay_admissions = audit.take_replay_admissions();
                if audit
                    .finish_durable(200, "response_cache_hit")
                    .await
                    .is_err()
                {
                    return reject(
                        &mut audit,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "usage_commit_unavailable",
                    );
                }
                cache.served();
                let replay_lease = value.lease();
                let mut response = tagged(Json(&*value).into_response(), &audit.id);
                let (parts, body) = response.into_parts();
                let source = body
                    .into_data_stream()
                    .map(|chunk| chunk.map_err(std::io::Error::other));
                response = Response::from_parts(
                    parts,
                    stream::bounded_replay(source, replay_lease, deadline, Some(replay_admissions)),
                );
                response.headers_mut().insert(
                    "x-sluice-response-cache",
                    header::HeaderValue::from_static("hit"),
                );
                return response;
            }
        }
        start_attempt(&mut audit, &mut tried, &mut candidate);
        let upstream_operation = candidate.converted.map_or(operation, |protocol| {
            bridges
                .get(&protocol)
                .expect("conversion selected")
                .operation
        });
        let upstream = &catalog.config.upstreams[&candidate.upstream];
        let base_url = &upstream.base_url;
        let job_provider = operation
            .is_job()
            .then_some(stored_job_provider.unwrap_or(upstream.video_provider));
        if stored_job_provider.is_some_and(|stored| stored != upstream.video_provider) {
            return reject(
                &mut audit,
                StatusCode::SERVICE_UNAVAILABLE,
                "job_provider_unavailable",
            );
        }
        let first_deadline = deadline.min(Instant::now() + first_timeout);
        let mut resource_id = context
            .previous
            .as_ref()
            .filter(|_| resource)
            .map(|r| r.upstream_id.as_str());
        if operation.is_cache_resource() {
            resource_id = resource_id.and_then(gemini_cache::vendor_id);
            if resource_id.is_none() {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "cache_store_unavailable",
                );
            }
        }
        let id_or_model = resource_id.unwrap_or(&candidate.model);
        let endpoint = match job_provider {
            Some(provider) => provider.path(upstream_operation, base_url, id_or_model),
            None => upstream_operation.path(base_url, id_or_model),
        };
        let Some(mut endpoint) = endpoint else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_upstream_request",
            );
        };
        if !g.permits_upstream(&endpoint) {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "upstream_egress_denied",
            );
        }
        let outbound = match upstream_operation {
            Operation::ResponsesGet
            | Operation::JobGet
            | Operation::JobArtifact
            | Operation::JobContent
            | Operation::JobRetain
            | Operation::GeminiCacheGet => g.client.get(endpoint),
            Operation::ResponsesDelete | Operation::JobDelete | Operation::GeminiCacheDelete => {
                g.client.delete(endpoint)
            }
            Operation::JobCreate if job_provider == Some(media_jobs::VideoProvider::Grok) => {
                let Some(payload) = media_jobs::VideoProvider::grok_body(&input, &candidate.model)
                else {
                    return reject(
                        &mut audit,
                        StatusCode::BAD_REQUEST,
                        "unsupported_grok_video_input",
                    );
                };
                g.client.post(endpoint).json(&payload)
            }
            Operation::GeminiCacheUpdate => {
                if let Some(mask) = cache_update_mask {
                    endpoint.query_pairs_mut().append_pair("updateMask", mask);
                }
                g.client.patch(endpoint).json(&input)
            }
            _ if upload.is_some() => {
                let upload = upload.as_ref().expect("parsed media upload");
                let (content_type, bytes) =
                    match timeout_at(first_deadline, upload.encode(&candidate.model)).await {
                        Ok(Ok(payload)) => payload,
                        _ => {
                            return reject(
                                &mut audit,
                                StatusCode::BAD_GATEWAY,
                                "invalid_upstream_media_upload",
                            );
                        }
                    };
                g.client
                    .post(endpoint)
                    .header(header::CONTENT_TYPE, content_type)
                    .body(bytes)
            }
            _ if candidate.converted.is_some() => {
                let converted = &mut bridges
                    .get_mut(&candidate.converted.expect("conversion selected"))
                    .expect("conversion selected")
                    .body;
                upstream_operation.rewrite_request(converted, &candidate.model);
                if matches!(upstream_operation, Operation::Chat | Operation::Responses)
                    && let Some(key) = &prompt_cache_key
                {
                    key.apply(converted, upstream_operation, name, &alias, &candidate);
                }
                g.client.post(endpoint).json(converted)
            }
            _ => {
                operation.rewrite_request(&mut input, &candidate.model);
                if let Some((reference, cached)) = cache_ref.as_ref().zip(cached.as_ref()) {
                    reference.rewrite(&mut input, &cached.upstream_id);
                }
                context.apply_request(&mut input);
                if let Some(key) = &prompt_cache_key {
                    key.apply(&mut input, operation, name, &alias, &candidate);
                }
                g.client.post(endpoint).json(&input)
            }
        };
        let mut outbound = outbound
            .header("traceparent", audit.outbound_traceparent())
            .header(
                header::ACCEPT,
                if operation == Operation::BedrockInvokeStream {
                    crate::bedrock_stream::CONTENT_TYPE
                } else if streaming && operation != Operation::BedrockConverseStream {
                    "text/event-stream"
                } else if operation == Operation::Speech {
                    "audio/*, application/octet-stream"
                } else if transcript_type.is_some() {
                    "text/plain, text/vtt, application/x-subrip"
                } else {
                    "application/json"
                },
            );
        if let Some(state) = &audit.trace.state {
            outbound = outbound.header("tracestate", state);
        }
        if operation == Operation::BedrockInvokeStream {
            outbound = outbound.header("x-amzn-bedrock-accept", "application/json");
        }
        if upstream_operation.protocol() == Protocol::Messages {
            let version = anthropic_headers
                .as_ref()
                .and_then(|(version, _)| version.clone())
                .unwrap_or_else(|| header::HeaderValue::from_static("2023-06-01"));
            outbound = outbound.header("anthropic-version", version);
            if candidate.converted.is_none()
                && let Some((_, beta)) = &anthropic_headers
            {
                for value in beta {
                    outbound = outbound.header("anthropic-beta", value);
                }
            }
        }
        let request = outbound.build();
        let Ok(mut request) = request else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_upstream_request",
            );
        };
        if !dispatch.allows(name).await {
            return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
        }
        match timeout_at(
            first_deadline,
            candidate.credential.authorize_for(
                &mut request,
                match upstream_operation.protocol() {
                    Protocol::Messages => Some("x-api-key"),
                    Protocol::Gemini => Some("x-goog-api-key"),
                    _ => None,
                },
            ),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(crate::credential::AuthFailure::Rejected)) => {
                g.backoff(&candidate, Scope::Account, None).await;
                audit.attempt("credential_rejected", 401, None);
                continue;
            }
            Ok(Err(crate::credential::AuthFailure::Temporary)) | Err(_) => {
                g.backoff(&candidate, Scope::Account, Some(Duration::from_secs(5)))
                    .await;
                audit.attempt("credential_temporarily_unavailable", 503, Some(5));
                continue;
            }
        }
        if !dispatch.allows(name).await {
            return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
        }
        if !g.model_allowed(name, &alias) {
            return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
        }
        if !g.routing.dispatchable(&candidate) {
            audit.attempt("account_changed_before_dispatch", 503, None);
            continue;
        }
        let submitted = if let Some(digest) = &job_digest {
            let store = job_store.expect("enabled media jobs");
            let binding = StoredResponse {
                public_id: media_jobs::public_id(&audit.id),
                upstream_id: String::new(),
                caller: name.to_owned(),
                alias: alias.clone(),
                upstream: candidate.upstream.clone(),
                account: candidate.account.clone(),
                model: candidate.model.clone(),
                base_url: base_url.clone(),
            };
            match timeout_at(
                first_deadline,
                store.claim(
                    binding.clone(),
                    idempotency.clone(),
                    digest.clone(),
                    job_provider.expect("video job provider"),
                ),
            )
            .await
            {
                Ok(Ok(JobClaim::New)) => {}
                Ok(Ok(JobClaim::Existing(record))) => {
                    return resource_result(
                        audit,
                        StatusCode::ACCEPTED,
                        media_jobs::local_status(&record),
                        "job_idempotent_reuse",
                    );
                }
                Ok(Err(JobError::Conflict)) => {
                    return reject(&mut audit, StatusCode::CONFLICT, "idempotency_conflict");
                }
                _ => {
                    return reject(
                        &mut audit,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "media_jobs_unavailable",
                    );
                }
            }
            if !dispatch.allows(name).await {
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
                return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
            }
            if !g.model_allowed(name, &alias) {
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
                return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
            }
            if !g.routing.dispatchable(&candidate) {
                audit.attempt("account_changed_before_dispatch", 503, None);
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "account_changed_before_dispatch",
                );
            }
            Some(binding)
        } else {
            None
        };
        if let Some(lease) = &context.lease
            && !matches!(timeout_at(first_deadline, lease.confirm()).await, Ok(true))
        {
            return reject(
                &mut audit,
                StatusCode::SERVICE_UNAVAILABLE,
                "resource_lease_unavailable",
            );
        }
        let dispatch_status = match audit
            .persist_dispatch(g.usage.as_ref(), dispatch.digest(), first_deadline)
            .await
        {
            Ok(true) => None,
            Ok(false) => Some((StatusCode::UNAUTHORIZED, "invalid_api_key")),
            Err(()) => Some((
                StatusCode::SERVICE_UNAVAILABLE,
                "usage_dispatch_unavailable",
            )),
        };
        if let Some((status, code)) = dispatch_status {
            if let (Some(binding), Some(store)) = (submitted.as_ref(), job_store) {
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
            }
            return reject(&mut audit, status, code);
        }
        if !g.model_allowed(name, &alias) {
            audit.confirm_not_dispatched();
            if let (Some(binding), Some(store)) = (submitted.as_ref(), job_store) {
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
            }
            return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
        }
        if !g.routing.dispatchable(&candidate) {
            audit.confirm_not_dispatched();
            audit.attempt("account_changed_before_dispatch", 503, None);
            if let (Some(binding), Some(store)) = (submitted.as_ref(), job_store) {
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "account_changed_before_dispatch",
                );
            }
            continue;
        }
        audit.dispatch_attempt();
        let sent_auth = request.headers().get(header::AUTHORIZATION).cloned();
        let response = match timeout_at(first_deadline, g.client.execute(request)).await {
            Ok(Ok(response)) => response,
            result if submitted.is_some() => {
                let binding = submitted.as_ref().expect("pending job");
                let status = if result.is_err() {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::BAD_GATEWAY
                };
                audit.attempt("job_submission_unknown", status.as_u16(), None);
                return resource_result(
                    audit,
                    status,
                    media_jobs::object(binding, "submission_unknown"),
                    "job_submission_unknown",
                );
            }
            Ok(Err(e)) if e.is_connect() => {
                g.backoff(&candidate, Scope::Upstream, Some(Duration::from_secs(5)))
                    .await;
                audit.attempt("connect_failed", 502, Some(5));
                continue;
            }
            Ok(Err(_)) => {
                audit.attempt("upstream_transport_error", 502, None);
                return reject(
                    &mut audit,
                    StatusCode::BAD_GATEWAY,
                    "upstream_transport_error",
                );
            }
            Err(_) => {
                audit.attempt("upstream_timeout", 504, None);
                return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout");
            }
        };
        let status = response.status();
        if let Some(binding) = &submitted
            && !status.is_success()
        {
            let store = job_store.expect("enabled media jobs");
            let rejected = matches!(
                status.as_u16(),
                400 | 401 | 403 | 404 | 413 | 415 | 422 | 429
            );
            if status == StatusCode::TOO_MANY_REQUESTS {
                g.backoff(
                    &candidate,
                    Scope::Account,
                    Some(retry_after(response.headers())),
                )
                .await;
            }
            if status == StatusCode::UNAUTHORIZED
                && candidate
                    .credential
                    .authentication_rejected(sent_auth.as_ref())
                    .await
            {
                g.backoff(&candidate, Scope::Account, None).await;
            }
            audit.attempt("upstream_job_submission_failed", status.as_u16(), None);
            let (outward, state) = if rejected {
                let _ = timeout_at(deadline, store.reject(name, &binding.public_id)).await;
                let outward = if matches!(status.as_u16(), 400 | 413 | 415 | 422 | 429) {
                    status
                } else {
                    StatusCode::BAD_GATEWAY
                };
                (outward, "rejected")
            } else {
                (StatusCode::BAD_GATEWAY, "submission_unknown")
            };
            return resource_result(
                audit,
                outward,
                media_jobs::object(binding, state),
                "upstream_job_submission_failed",
            );
        }
        match status {
            StatusCode::UNAUTHORIZED => {
                if candidate
                    .credential
                    .authentication_rejected(sent_auth.as_ref())
                    .await
                {
                    g.backoff(&candidate, Scope::Account, None).await;
                    audit.attempt("account_unauthorized", 401, None);
                } else {
                    audit.attempt("access_token_rejected", 401, None);
                }
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let duration = retry_after(response.headers());
                let (scope, reason) = if response
                    .headers()
                    .get("x-ratelimit-scope")
                    .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"account"))
                {
                    (Scope::Account, "account_rate_limited")
                } else {
                    (Scope::Upstream, "upstream_rate_limited")
                };
                g.backoff(&candidate, scope, Some(duration)).await;
                audit.attempt(reason, 429, Some(duration.as_secs()));
            }
            status
                if status == StatusCode::OK
                    || ((operation.is_job() || operation.is_cache()) && status.is_success()) =>
            {
                candidate
                    .credential
                    .authentication_accepted(sent_auth.as_ref())
                    .await;
                audit.attempt("accepted", status.as_u16(), None);
                context.prepare_write(
                    &audit.caller,
                    &alias,
                    &candidate.upstream,
                    &candidate.account,
                    &candidate.model,
                    base_url,
                );
                let job_reply = job_store
                    .zip(submitted.as_ref().or(context.previous.as_ref()))
                    .map(|(store, binding)| {
                        (
                            store,
                            binding.clone(),
                            job_provider.expect("video job provider"),
                        )
                    });
                let cache_reply = if operation == Operation::GeminiCacheCreate {
                    cache_store.map(|store| {
                        (
                            store,
                            StoredResponse {
                                public_id: gemini_cache::public_name(&audit.id),
                                upstream_id: String::new(),
                                caller: name.to_owned(),
                                alias: alias.clone(),
                                upstream: candidate.upstream.clone(),
                                account: candidate.account.clone(),
                                model: candidate.model.clone(),
                                base_url: base_url.clone(),
                            },
                        )
                    })
                } else if operation.is_cache_resource() {
                    cache_store.zip(cached.clone())
                } else {
                    None
                };
                return complete(
                    response,
                    audit,
                    alias,
                    operation,
                    context,
                    ReplyTiming {
                        streaming,
                        deadline,
                        first_deadline,
                        upstream_operation,
                        transcript_type,
                        job_reply,
                        cache_reply,
                        system_answers,
                        conversion_request: &input,
                        exact_key,
                    },
                    g,
                )
                .await;
            }
            StatusCode::NOT_FOUND if resource => {
                audit.attempt("upstream_rejected", 404, None);
                let code = if operation.is_job() {
                    "job_not_found"
                } else if operation.is_cache_resource() {
                    if let Some((store, binding)) = cache_store.zip(cached.as_ref()) {
                        let _ =
                            timeout_at(deadline, store.remove(&binding.caller, &binding.public_id))
                                .await;
                    }
                    "cached_content_not_found"
                } else {
                    "response_not_found"
                };
                return reject(&mut audit, StatusCode::NOT_FOUND, code);
            }
            _ => {
                audit.attempt("upstream_rejected", status.as_u16(), None);
                let outward = if matches!(status.as_u16(), 400 | 413 | 422) {
                    status
                } else {
                    StatusCode::BAD_GATEWAY
                };
                return reject(&mut audit, outward, "upstream_request_failed");
            }
        }
    }
    reject(
        &mut audit,
        StatusCode::SERVICE_UNAVAILABLE,
        "no_available_upstream",
    )
}

pub(crate) struct EventAdmission {
    local: crate::traffic::Admission,
    shared: crate::distributed_traffic::SharedAdmission,
}

impl EventAdmission {
    pub(crate) fn settle(&mut self, input: Option<u64>, output: Option<u64>) {
        self.local.settle_tokens(input, output);
        self.shared.settle_tokens(input, output);
    }
}

#[derive(Clone, Copy)]
pub(crate) struct EventRejection {
    pub status: u16,
    pub code: &'static str,
    pub scope: &'static str,
    pub kind: &'static str,
    pub retry_after: Option<u64>,
}

impl EventRejection {
    fn limited(limit: Limited) -> Self {
        Self {
            status: 429,
            code: limit.code(),
            scope: limit.scope,
            kind: limit.kind,
            retry_after: limit.retry_after,
        }
    }
    pub(crate) fn busy(code: &'static str) -> Self {
        Self {
            status: 429,
            code,
            scope: "connection",
            kind: "concurrency",
            retry_after: None,
        }
    }
    fn unavailable() -> Self {
        Self {
            status: 503,
            code: "distributed_traffic_unavailable",
            scope: "distributed",
            kind: "unavailable",
            retry_after: None,
        }
    }
    pub(crate) fn frame(self, audit: &Audit, candidate: &Candidate) -> String {
        tracing::info!(event="websocket_event_rejected", request_id=%audit.id, trace_id=%audit.trace.id,
            route_revision=%candidate.revision, caller=%audit.caller, alias=%audit.alias,
            upstream=%candidate.upstream, account=%candidate.account, scope=self.scope, kind=self.kind,
            status=self.status, code=self.code, retry_after=self.retry_after);
        crate::metrics::websocket_event_rejected(self.scope, self.kind);
        let mut error = json!({"type":"error", "status":self.status, "request_id":audit.id,
            "error":{"type":if self.status == 429 {"rate_limit_error"} else {"server_error"},
                "code":self.code, "message":if self.status == 429 {"websocket event rate limited"} else {"websocket event admission unavailable"},
                "scope":self.scope, "kind":self.kind}});
        if let Some(seconds) = self.retry_after {
            error["error"]["retry_after"] = json!(seconds);
        }
        error.to_string()
    }
}

pub(crate) async fn admit_websocket_event(
    g: &Gateway,
    audit: &Audit,
    candidate: &Candidate,
) -> Result<EventAdmission, EventRejection> {
    let mut local = crate::traffic::Admission::default();
    local.identity = audit.admission.identity.clone();
    g.routing
        .admit_fixed(&audit.caller, &audit.alias, candidate, &mut local)
        .map_err(EventRejection::limited)?;
    tracing::info!(event="websocket_event_admission_started", request_id=%audit.id, route_revision=%candidate.revision,
        caller=%audit.caller, alias=%audit.alias);
    let mut shared = crate::distributed_traffic::SharedAdmission::default();
    if let Some(manager) = &g.distributed_traffic {
        let id = uuid::Uuid::new_v4().to_string();
        let ticket = Ticket {
            identity: &local.identity,
            id: &id,
            caller: &audit.caller,
            alias: &audit.alias,
            upstream: &candidate.upstream,
            account: &candidate.account,
        };
        match timeout(
            FIRST,
            manager.acquire(&g.config.traffic, ticket, &mut shared),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(SharedError::Limited(limit))) => return Err(EventRejection::limited(limit)),
            _ => return Err(EventRejection::unavailable()),
        }
    }
    tracing::info!(event="websocket_event_admitted", request_id=%audit.id, trace_id=%audit.trace.id,
        route_revision=%candidate.revision, caller=%audit.caller, alias=%audit.alias,
        upstream=%candidate.upstream, account=%candidate.account);
    Ok(EventAdmission { local, shared })
}

async fn next_candidate(
    g: &Gateway,
    route: &RouteRequest<'_>,
    tried: &HashSet<(String, String)>,
    audit: &mut Audit,
    deadline: Instant,
) -> Result<Candidate, Box<Response>> {
    if audit.shared_order.is_none()
        && route.session.is_none()
        && route.pinned.is_none()
        && let Some(shared) = &g.distributed_traffic
    {
        match timeout_at(deadline, shared.rotation_ticket(route.alias)).await {
            Ok(Ok(ticket)) => audit.shared_order = Some(ticket),
            _ => {
                return Err(Box::new(reject(
                    audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "distributed_traffic_unavailable",
                )));
            }
        }
    }
    let mut excluded_accounts = tried.clone();
    tracing::info!(event="trace_admission_started", trace_id=%audit.trace.id, span_id=%audit.trace.span,
        request_id=%audit.id, route_revision=%audit.route_revision, caller=route.caller, alias=route.alias, attempt=tried.len()+1);
    let mut account_limit = None;
    loop {
        let decision = if let Some(order) = audit.shared_order {
            g.routing
                .next_with_order(route, &excluded_accounts, &mut audit.admission, Some(order))
        } else {
            g.routing
                .next(route, &excluded_accounts, &mut audit.admission)
        };
        audit.route_revision.clone_from(&decision.revision);
        for (index, reason) in decision.excluded {
            let target = &route.config.models[route.alias][index];
            tracing::info!(event="route_excluded", trace_id=%audit.trace.id, span_id=%audit.trace.span, request_id=%audit.id, caller=route.caller, alias=route.alias,
                route_revision=%audit.route_revision, upstream=%target.upstream, model=%target.model, attempt=tried.len()+1, reason);
        }
        let candidate = decision.candidate.map_err(|error| {
            let (status, code) = match error {
                NoRoute::Traffic(limit) => return Box::new(traffic_rejection(audit, limit)),
                NoRoute::Unsupported => (StatusCode::BAD_REQUEST, "unsupported_model_capabilities"),
                NoRoute::ContextConflict => (StatusCode::CONFLICT, "incompatible_session_context"),
                NoRoute::Unavailable => {
                    if let Some(limit) = account_limit {
                        return Box::new(traffic_rejection(audit, limit));
                    }
                    (StatusCode::SERVICE_UNAVAILABLE, "no_available_upstream")
                }
                NoRoute::SessionCapacity => {
                    (StatusCode::SERVICE_UNAVAILABLE, "session_capacity_reached")
                }
            };
            Box::new(reject(audit, status, code))
        })?;
        tracing::info!(event="trace_route_selected", trace_id=%audit.trace.id, span_id=%audit.trace.span,
            request_id=%audit.id, caller=route.caller, alias=route.alias, attempt=tried.len()+1,
            route_revision=%candidate.revision, upstream=%candidate.upstream, model=%candidate.model, account=%candidate.account);
        let Some(shared) = &g.distributed_traffic else {
            return Ok(candidate);
        };
        let ticket = Ticket {
            identity: &audit.admission.identity,
            id: &audit.id,
            caller: route.caller,
            alias: route.alias,
            upstream: &candidate.upstream,
            account: &candidate.account,
        };
        let unmetered = crate::traffic::TrafficConfig::default();
        let traffic = if g.config.traffic.websocket_events
            && matches!(
                route.requirements.protocol(),
                Protocol::Realtime | Protocol::ResponsesWebSocket
            ) {
            &unmetered
        } else {
            &g.config.traffic
        };
        match timeout_at(
            deadline,
            shared.acquire(traffic, ticket, &mut audit.shared_admission),
        )
        .await
        {
            Ok(Ok(())) => {
                if let Err(error) = g.routing.confirm_session(&candidate) {
                    let (status, code) = if error == NoRoute::SessionCapacity {
                        (StatusCode::SERVICE_UNAVAILABLE, "session_capacity_reached")
                    } else {
                        (StatusCode::CONFLICT, "incompatible_session_context")
                    };
                    return Err(Box::new(reject(audit, status, code)));
                }
                return Ok(candidate);
            }
            Ok(Err(SharedError::Limited(limit)))
                if matches!(limit.scope, "account" | "upstream") =>
            {
                account_limit = Some(limit);
                excluded_accounts.insert((candidate.upstream, candidate.account));
            }
            Ok(Err(SharedError::Limited(limit))) => {
                return Err(Box::new(traffic_rejection(audit, limit)));
            }
            Ok(Err(SharedError::Cooling {
                upstream,
                remaining_ms,
            })) => {
                let scope = if upstream {
                    Scope::Upstream
                } else {
                    Scope::Account
                };
                g.routing
                    .backoff(&candidate, scope, Some(Duration::from_millis(remaining_ms)));
                if upstream {
                    excluded_accounts.extend(
                        route.config.upstreams[&candidate.upstream]
                            .accounts
                            .keys()
                            .map(|account| (candidate.upstream.clone(), account.clone())),
                    );
                }
                tracing::info!(event="distributed_cooldown_excluded", request_id=%audit.id,
                    upstream=%candidate.upstream, account=%candidate.account, upstream_scope=upstream);
                excluded_accounts.insert((candidate.upstream, candidate.account));
            }
            _ => {
                tracing::warn!(event="distributed_traffic_unavailable", request_id=%audit.id);
                return Err(Box::new(reject(
                    audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "distributed_traffic_unavailable",
                )));
            }
        }
    }
}

pub(crate) async fn require_shared_usage(
    State(g): State<Arc<Gateway>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    // Health and the admin status stay reachable: status reads only this
    // node's memory and is how an operator watches a store outage recover.
    if !matches!(request.uri().path(), "/healthz" | "/admin/v1/status")
        && !g.shared_usage_ready().await
    {
        let mut audit = Audit::with_headers(request.headers());
        audit.route_revision = g.routing.current_revision();
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "shared_usage_unavailable",
        );
    }
    next.run(request).await
}

pub async fn ready(State(g): State<Arc<Gateway>>) -> StatusCode {
    if let Some(shared) = &g.distributed_traffic
        && !shared.check_ready().await
    {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    StatusCode::OK
}

async fn reserve_caller_budget(
    g: &Gateway,
    audit: &mut Audit,
    deadline: Instant,
) -> Result<(), Box<Response>> {
    let Some(usage) = g.config.usage.as_ref() else {
        return Ok(());
    };
    if usage.pause_billable {
        return Err(Box::new(reject(
            audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "billing_circuit_open",
        )));
    }
    let Some(policy) = g.budget_policy(&audit.caller) else {
        return Ok(());
    };
    let policy = &policy;
    if !g
        .pricing
        .as_ref()
        .is_some_and(|pricing| pricing.sales.contains_key(&audit.alias))
    {
        return Err(Box::new(reject(
            audit,
            StatusCode::PAYMENT_REQUIRED,
            "model_unpriced",
        )));
    }
    let options = crate::usage_store::ReserveOptions {
        wallet_enabled: g.wallet_enabled(&audit.caller),
        required_alias: g
            .subscription_required(&audit.caller)
            .then_some(audit.alias.as_str()),
    };
    let store = g.usage.as_ref().expect("validated budget has store");
    let currency = &g
        .pricing
        .as_ref()
        .expect("validated budget has pricing")
        .currency;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    match timeout_at(
        deadline,
        store.reserve_budget(&audit.caller, &audit.id, policy, currency, now, options),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(crate::usage_store::BudgetError::Exhausted)) => {
            tracing::info!(event="budget_rejected", request_id=%audit.id, caller=%audit.caller, alias=%audit.alias);
            Err(Box::new(reject(
                audit,
                StatusCode::PAYMENT_REQUIRED,
                "budget_exhausted",
            )))
        }
        Ok(Err(crate::usage_store::BudgetError::WalletInsufficient)) => {
            tracing::info!(event="wallet_rejected", request_id=%audit.id, caller=%audit.caller, alias=%audit.alias);
            Err(Box::new(reject(
                audit,
                StatusCode::PAYMENT_REQUIRED,
                "wallet_insufficient",
            )))
        }
        Ok(Err(crate::usage_store::BudgetError::SubscriptionRequired)) => Err(Box::new(reject(
            audit,
            StatusCode::PAYMENT_REQUIRED,
            "subscription_required",
        ))),
        Ok(Err(crate::usage_store::BudgetError::SubscriptionModelDenied)) => Err(Box::new(reject(
            audit,
            StatusCode::FORBIDDEN,
            "subscription_model_denied",
        ))),
        Ok(Err(crate::usage_store::BudgetError::SubscriptionQuota)) => Err(Box::new(reject(
            audit,
            StatusCode::TOO_MANY_REQUESTS,
            "subscription_quota_exhausted",
        ))),
        _ => Err(Box::new(reject(
            audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "budget_unavailable",
        ))),
    }
}

fn start_attempt(
    audit: &mut Audit,
    tried: &mut HashSet<(String, String)>,
    candidate: &mut Candidate,
) {
    audit.scheduler_guard = candidate.scheduler_guard.take();
    tried.insert((candidate.upstream.clone(), candidate.account.clone()));
    audit.attempts = tried.len();
    audit.upstream.clone_from(&candidate.upstream);
    audit.model.clone_from(&candidate.model);
    audit.account.clone_from(&candidate.account);
    audit.route_revision.clone_from(&candidate.revision);
    audit.begin_attempt();
}

fn session_id(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut values = headers.get_all("x-sluice-session").iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    let text = first.to_str().map_err(|_| ())?;
    if values.next().is_some()
        || text.is_empty()
        || text.len() > 128
        || !text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
    {
        return Err(());
    }
    Ok(Some(text))
}

pub(crate) fn retry_after(headers: &HeaderMap) -> Duration {
    let Some(text) = headers
        .get(header::RETRY_AFTER)
        .and_then(|h| h.to_str().ok())
    else {
        return Duration::from_secs(30);
    };
    let seconds = text.parse::<u64>().ok().or_else(|| {
        let date = httpdate::parse_http_date(text).ok()?;
        Some(
            date.duration_since(SystemTime::now())
                .unwrap_or_default()
                .as_secs()
                .saturating_add(1),
        )
    });
    Duration::from_secs(seconds.unwrap_or(30).max(1))
}

struct ReplyTiming<'a> {
    streaming: bool,
    deadline: Instant,
    first_deadline: Instant,
    upstream_operation: Operation,
    transcript_type: Option<&'static str>,
    job_reply: Option<(&'a JobStore, StoredResponse, media_jobs::VideoProvider)>,
    cache_reply: Option<(&'a ResponseStore, StoredResponse)>,
    system_answers: Option<crate::system_one::ExpectedAnswers>,
    conversion_request: &'a Value,
    exact_key: Option<[u8; 32]>,
}

async fn retained_result(
    artifact: crate::media_artifacts::RetainedArtifact,
    operation: Operation,
    id: &str,
    mut audit: Audit,
    deadline: Instant,
    lease: Option<ResourceLease>,
) -> Response {
    if operation == Operation::JobRetain {
        return resource_result(
            audit,
            StatusCode::OK,
            json!({"id":id,"content_type":artifact.mime,"size_bytes":artifact.bytes,"expires_at":artifact.expires_at}),
            "artifact_retained",
        );
    }
    use crate::media_artifacts::RetainedBody;
    use tokio::io::AsyncReadExt as _;
    let crate::media_artifacts::RetainedArtifact {
        body, mime, bytes, ..
    } = artifact;
    let request_id = audit.id.clone();
    let body = match body {
        RetainedBody::Object(response) => {
            let first_deadline = deadline.min(Instant::now() + FIRST);
            match stream::relay_binary(
                response,
                audit,
                deadline,
                first_deadline,
                bytes as usize,
                stream::BinaryStreamKind::JobArtifact,
            )
            .await
            {
                Ok(body) => match lease {
                    Some(lease) => {
                        let mut stream = body.into_data_stream();
                        axum::body::Body::from_stream(async_stream::stream! {
                            while let Some(chunk) = stream.next().await {
                                if !lease.live() {
                                    yield Err(axum::Error::new(std::io::Error::other(
                                        "resource lease unavailable",
                                    )));
                                    break;
                                }
                                yield chunk;
                            }
                        })
                    }
                    None => body,
                },
                Err((mut audit, status)) => {
                    return reject(
                        &mut audit,
                        StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                        "retained_artifact_read_failed",
                    );
                }
            }
        }
        RetainedBody::File(mut file) => {
            let stream = async_stream::stream! {
                let mut remaining = bytes;
                let mut buffer = vec![0; 64 * 1024];
                while remaining > 0 {
                    let capacity = buffer.len().min(remaining as usize);
                    let size = match timeout_at(deadline, file.read(&mut buffer[..capacity])).await {
                        Ok(Ok(size)) if size > 0 => size,
                        _ => {
                            audit.finish(502, "retained_artifact_read_failed");
                            yield Err(std::io::Error::other("retained artifact read failed"));
                            return;
                        }
                    };
                    remaining -= size as u64;
                    audit.first_byte();
                    yield Ok(bytes::Bytes::copy_from_slice(&buffer[..size]));
                }
                audit.finish(200, "success");
            };
            axum::body::Body::from_stream(stream)
        }
        RetainedBody::Empty => {
            return reject(
                &mut audit,
                StatusCode::SERVICE_UNAVAILABLE,
                "artifact_storage_unavailable",
            );
        }
    };
    let response = (
        [
            (header::CONTENT_TYPE, mime),
            (header::CONTENT_DISPOSITION, "attachment"),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
        .into_response();
    tagged(response, &request_id)
}

async fn retain_job_artifact(
    vault: &media_jobs::ArtifactRetention,
    downloader: &media_jobs::ArtifactDownloader,
    binding: &StoredResponse,
    value: &Value,
    mut audit: Audit,
    deadline: Instant,
    lease: Option<ResourceLease>,
) -> Response {
    let url = match media_jobs::artifact_url(binding, value) {
        Ok(url) => url,
        Err((status, reason)) => return reject(&mut audit, status, reason),
    };
    let (response, kind) = match downloader
        .fetch(url, deadline.min(Instant::now() + FIRST))
        .await
    {
        Ok(result) => result,
        Err((status, reason)) => return reject(&mut audit, status, reason),
    };
    let artifact = match vault
        .retain(
            &binding.public_id,
            response,
            kind,
            downloader.max_bytes,
            deadline,
            lease.as_ref(),
        )
        .await
    {
        Ok(artifact) => artifact,
        Err((status, reason)) => return reject(&mut audit, status, reason),
    };
    if let Err((status, reason)) =
        crate::media_artifacts::s3::confirm_lease(lease.as_ref(), deadline).await
    {
        return reject(&mut audit, status, reason);
    }
    retained_result(
        artifact,
        Operation::JobRetain,
        &binding.public_id,
        audit,
        deadline,
        lease,
    )
    .await
}

async fn download_job_artifact(
    downloader: &media_jobs::ArtifactDownloader,
    binding: &StoredResponse,
    value: &Value,
    mut audit: Audit,
    deadline: Instant,
) -> Response {
    let url = match media_jobs::artifact_url(binding, value) {
        Ok(url) => url,
        Err((status, reason)) => return reject(&mut audit, status, reason),
    };
    let first_deadline = deadline.min(Instant::now() + FIRST);
    let (response, kind) = match downloader.fetch(url, first_deadline).await {
        Ok(result) => result,
        Err((status, reason)) => return reject(&mut audit, status, reason),
    };
    let id = audit.id.clone();
    match stream::relay_binary(
        response,
        audit,
        deadline,
        first_deadline,
        downloader.max_bytes,
        stream::BinaryStreamKind::JobArtifact,
    )
    .await
    {
        Ok(body) => tagged(
            (
                [
                    (header::CONTENT_TYPE, kind),
                    (header::CONTENT_DISPOSITION, "attachment"),
                    (header::CACHE_CONTROL, "no-store"),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                ],
                body,
            )
                .into_response(),
            &id,
        ),
        Err((mut audit, status)) => reject(
            &mut audit,
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
            "job_artifact_download_failed",
        ),
    }
}

async fn complete(
    mut response: reqwest::Response,
    mut audit: Audit,
    alias: String,
    operation: Operation,
    mut context: ResponseContext,
    timing: ReplyTiming<'_>,
    gateway: &Gateway,
) -> Response {
    let store = gateway.response_store.as_ref();
    let ReplyTiming {
        streaming,
        deadline,
        first_deadline,
        upstream_operation,
        transcript_type,
        job_reply,
        cache_reply,
        system_answers,
        conversion_request,
        exact_key,
    } = timing;
    if matches!(
        operation,
        Operation::BedrockConverseStream | Operation::BedrockInvokeStream
    ) {
        let valid = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| {
                v.trim()
                    .eq_ignore_ascii_case(crate::bedrock_stream::CONTENT_TYPE)
            });
        if !valid {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "expected_bedrock_event_stream",
            );
        }
        let id = audit.id.clone();
        return match crate::bedrock_stream::relay(
            response,
            audit,
            deadline,
            first_deadline,
            MAX_RESPONSE_BYTES,
            operation == Operation::BedrockInvokeStream,
        )
        .await
        {
            Ok(body) => {
                let mut response = (
                    [
                        (header::CONTENT_TYPE, crate::bedrock_stream::CONTENT_TYPE),
                        (header::CACHE_CONTROL, "no-store"),
                        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                    ],
                    body,
                )
                    .into_response();
                if operation == Operation::BedrockInvokeStream {
                    response.headers_mut().insert(
                        "x-amzn-bedrock-content-type",
                        header::HeaderValue::from_static("application/json"),
                    );
                }
                tagged(response, &id)
            }
            Err((mut audit, status)) => reject(
                &mut audit,
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                "upstream_bedrock_stream_failed",
            ),
        };
    }
    if streaming {
        let valid = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"));
        if !valid {
            return reject(&mut audit, StatusCode::BAD_GATEWAY, "expected_event_stream");
        }
        let id = audit.id.clone();
        let result = if upstream_operation == operation {
            stream::relay(
                response,
                audit,
                alias,
                deadline,
                first_deadline,
                operation,
                stream::NativeRelayContext {
                    response: context,
                    cache: gateway
                        .response_cache
                        .as_ref()
                        .zip(exact_key)
                        .map(|(cache, key)| (Arc::clone(cache), key)),
                },
            )
            .await
        } else {
            let adapter = BridgeStream::new(
                operation,
                upstream_operation,
                alias.clone(),
                conversion_request.clone(),
            );
            stream::relay_bridged(
                response,
                audit,
                alias,
                deadline,
                first_deadline,
                upstream_operation,
                adapter,
            )
            .await
        };
        return match result {
            Ok(body) => tagged(
                (
                    [
                        (header::CONTENT_TYPE, "text/event-stream"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    body,
                )
                    .into_response(),
                &id,
            ),
            Err((mut audit, status)) => reject(
                &mut audit,
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                "upstream_stream_failed",
            ),
        };
    }
    if operation == Operation::Speech {
        let Some(content_type) = stream::audio_content_type(response.headers()) else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_audio_content_type",
            );
        };
        let id = audit.id.clone();
        return match stream::relay_binary(
            response,
            audit,
            deadline,
            first_deadline,
            MAX_RESPONSE_BYTES,
            stream::BinaryStreamKind::Audio,
        )
        .await
        {
            Ok(body) => tagged(
                (
                    [
                        (header::CONTENT_TYPE, content_type),
                        (
                            header::CACHE_CONTROL,
                            header::HeaderValue::from_static("no-store"),
                        ),
                        (
                            header::X_CONTENT_TYPE_OPTIONS,
                            header::HeaderValue::from_static("nosniff"),
                        ),
                    ],
                    body,
                )
                    .into_response(),
                &id,
            ),
            Err((mut audit, status)) => reject(
                &mut audit,
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                "upstream_audio_failed",
            ),
        };
    }
    let max_bytes = if matches!(operation, Operation::ImageGenerate | Operation::ImageEdit) {
        MAX_IMAGE_REPLY_BYTES
    } else {
        MAX_RESPONSE_BYTES
    };
    if transcript_type.is_some() && !media_upload::is_text_transcript(response.headers()) {
        return reject(
            &mut audit,
            StatusCode::BAD_GATEWAY,
            "invalid_transcript_content_type",
        );
    }
    let mut data = Vec::new();
    loop {
        let until = if data.is_empty() {
            first_deadline
        } else {
            deadline
        };
        match timeout_at(until, response.chunk()).await {
            Ok(Ok(Some(chunk))) if data.len().saturating_add(chunk.len()) <= max_bytes => {
                if !chunk.is_empty() && operation != Operation::JobContent {
                    audit.first_byte();
                }
                data.extend_from_slice(&chunk);
            }
            Ok(Ok(None)) => break,
            Err(_) => return reject(&mut audit, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout"),
            _ => return reject(&mut audit, StatusCode::BAD_GATEWAY, "invalid_upstream_body"),
        }
    }
    if let Some(content_type) = transcript_type {
        let Ok(text) = String::from_utf8(data) else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_transcript_text",
            );
        };
        if audit.finish_durable(200, "success").await.is_err() {
            return reject(
                &mut audit,
                StatusCode::SERVICE_UNAVAILABLE,
                "usage_commit_unavailable",
            );
        }
        return tagged(
            (
                [
                    (header::CONTENT_TYPE, content_type),
                    (header::CACHE_CONTROL, "no-store"),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                ],
                text,
            )
                .into_response(),
            &audit.id,
        );
    }
    if matches!(
        operation,
        Operation::JobDelete | Operation::GeminiCacheDelete
    ) && data.is_empty()
    {
        data.extend_from_slice(b"{}");
    }
    let Ok(mut value) = serde_json::from_slice::<Value>(&data) else {
        return reject(&mut audit, StatusCode::BAD_GATEWAY, "invalid_upstream_json");
    };
    if upstream_operation.is_billable()
        && let Some(usage) = upstream_operation.usage(&value)
    {
        audit.usage(&usage);
    }
    if let Some((_, binding, media_jobs::VideoProvider::Grok)) = job_reply.as_ref() {
        let Some(normalized) =
            media_jobs::VideoProvider::normalize_grok(operation, binding, &value)
        else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_grok_video_reply",
            );
        };
        value = normalized;
    }
    if !upstream_operation.valid_reply(&value) {
        return reject(
            &mut audit,
            StatusCode::BAD_GATEWAY,
            "invalid_upstream_completion",
        );
    }
    if upstream_operation != operation
        && upstream_operation.conversion_json_terminal(&value)
        && let Some(usage) = upstream_operation.usage(&value)
    {
        audit.validated_terminal_usage(&usage);
    }
    if context.lease.as_ref().is_some_and(|lease| !lease.live()) {
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "resource_lease_unavailable",
        );
    }
    if let Some((store, binding, _)) = job_reply {
        if operation == Operation::JobRetain {
            let downloader = gateway
                .artifact_downloader
                .as_ref()
                .expect("enabled artifact download");
            let vault = downloader
                .vault
                .as_ref()
                .expect("enabled artifact retention");
            return retain_job_artifact(
                vault,
                downloader,
                &binding,
                &value,
                audit,
                deadline,
                context.lease.take(),
            )
            .await;
        }
        if operation == Operation::JobContent {
            let downloader = gateway
                .artifact_downloader
                .as_ref()
                .expect("enabled artifact download");
            return download_job_artifact(downloader, &binding, &value, audit, deadline).await;
        }
        return match media_jobs::reply(operation, &binding, store, &value, deadline).await {
            Ok((status, body)) => resource_result(audit, status, body, "success"),
            Err((status, reason)) => reject(&mut audit, status, reason),
        };
    }
    if let Some((store, binding)) = cache_reply {
        return match gemini_cache::reply(operation, store, binding, &value, deadline).await {
            Ok(body) => resource_result(audit, StatusCode::OK, body, "success"),
            Err((status, reason)) => reject(&mut audit, status, reason),
        };
    }
    if system_answers
        .as_ref()
        .is_some_and(|expected| !expected.matches(&value))
    {
        return reject(
            &mut audit,
            StatusCode::BAD_GATEWAY,
            "system_one_answers_mismatch",
        );
    }
    if upstream_operation != operation {
        let Ok(translated) = Bridge::public_reply(
            operation,
            upstream_operation,
            &value,
            &alias,
            conversion_request,
        ) else {
            return reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "unsupported_upstream_conversion",
            );
        };
        value = translated;
    }
    if matches!(
        operation,
        Operation::ResponsesGet | Operation::ResponsesDelete
    ) {
        let record = context.previous.as_ref().expect("resource has owner");
        if value.get("id").and_then(Value::as_str) != Some(&record.upstream_id) {
            return reject(&mut audit, StatusCode::BAD_GATEWAY, "response_id_mismatch");
        }
        value["id"] = Value::String(record.public_id.clone());
        if operation == Operation::ResponsesDelete
            && store
                .expect("resource store")
                .remove(&audit.caller, &record.public_id)
                .await
                .is_err()
        {
            return reject(
                &mut audit,
                StatusCode::SERVICE_UNAVAILABLE,
                "response_store_unavailable",
            );
        }
    }
    if context.apply_reply(&mut value).await.is_err() {
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "response_store_unavailable",
        );
    }
    operation.rewrite_reply(&mut value, &alias);
    if operation == Operation::Moderations
        && let Some(results) = value.get("results").and_then(Value::as_array)
    {
        let flagged = results
            .iter()
            .filter(|entry| entry["flagged"] == Value::Bool(true))
            .count();
        tracing::info!(
            event = "moderation_summary",
            request_id = %audit.id,
            caller = %audit.caller,
            alias = %audit.alias,
            checked = results.len(),
            flagged,
        );
    }
    if matches!(operation, Operation::Chat | Operation::Embeddings) && value.get("model").is_none()
    {
        value["model"] = Value::String(alias);
    }
    let cache_reply_eligible =
        exact_key.is_some() && crate::response_cache::protocol::eligible_reply(operation, &value);
    if cache_reply_eligible {
        audit.require_durable_usage();
    }
    if audit.finish_durable(200, "success").await.is_err() {
        return reject(
            &mut audit,
            StatusCode::SERVICE_UNAVAILABLE,
            "usage_commit_unavailable",
        );
    }
    if let (Some(cache), Some(key)) = (&gateway.response_cache, exact_key)
        && cache_reply_eligible
    {
        cache.put(key, &value);
    }
    tagged(Json(value).into_response(), &audit.id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn identity_lookup_deadline_rejects_unfinished_and_failed_queries() {
        let pending = std::future::pending::<Result<crate::traffic::Identity, ()>>();
        assert!(
            identity_with_deadline(Instant::now(), pending)
                .await
                .is_err()
        );
        assert!(
            identity_with_deadline(Instant::now() + FIRST, async { Err(()) })
                .await
                .is_err()
        );
        assert!(
            identity_with_deadline(Instant::now() + FIRST, async {
                Ok(crate::traffic::Identity::default())
            })
            .await
            .is_ok()
        );
    }
    #[test]
    fn rate_backoff_accepts_seconds_and_handles_invalid_headers() {
        let mut headers = HeaderMap::new();
        assert_eq!(retry_after(&headers).as_secs(), 30);
        headers.insert(header::RETRY_AFTER, "7".parse().unwrap());
        assert_eq!(retry_after(&headers).as_secs(), 7);
        headers.insert(header::RETRY_AFTER, "invalid".parse().unwrap());
        assert_eq!(retry_after(&headers).as_secs(), 30);
    }
}
