mod admin_http;
mod admin_mcp;
mod admin_state;
mod audit;
mod auth;
mod backup;
mod bedrock_stream;
mod bridge;
mod budget_http;
mod business_mcp;
mod capabilities;
mod chat_request_policy;
mod cluster;
mod config;
mod credential;
mod deployment_http;
mod deployment_jobs;
mod desktop;
mod distributed_traffic;
mod egress;
mod extension_http;
mod gateway;
mod gemini_cache;
mod identity_http;
mod local_auth;
mod local_auth_crypto;
mod local_auth_http;
mod local_passkey_http;
mod marketplace_http;
mod mcp_http;
mod mcp_oauth;
mod mcp_tools;
mod media_artifacts;
mod media_jobs;
mod media_jobs_store;
mod media_upload;
mod member_keys_http;
mod metrics;
mod network;
mod oidc;
mod oidc_http;
mod portal_http;
mod pricing;
mod probe;
mod prompt_cache;
mod protocol;
mod provider_bill_feeds;
mod provider_bills_http;
mod realtime_audio;
mod realtime_transport;
mod referral_http;
mod relay;
mod response_cache;
mod response_context;
mod response_store;
mod responses_ws_transport;
mod routing;
mod routing_policy;
mod scheduler;
mod settings_http;
mod stream;
mod stripe;
mod stripe_http;
mod subscription_http;
mod system_one;
mod team_members_http;
mod telemetry;
mod traffic;
mod usage_http;
mod usage_store;
mod voucher_http;
mod wallet_http;

use axum::{
    Router,
    http::StatusCode,
    routing::{get, post, put},
};
use config::Config;
use std::{env, error::Error, fs, sync::Arc};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
    let path = env::var_os("SLUICE_CONFIG").unwrap_or_else(|| "sluice.toml".into());
    let path = std::path::PathBuf::from(path);
    let args: Vec<_> = env::args_os().skip(1).collect();
    let desktop_mode = desktop::mode(&args);
    if desktop_mode.is_none() && run_maintenance(&path, &args).await? {
        return Ok(());
    }
    let source = read_config_source(&path)?;
    let config = parse_config(&source)?;
    let addr = config.listen;
    if desktop_mode.is_some() {
        desktop::validate(addr)?;
    }
    let node = config
        .distributed_traffic
        .as_ref()
        .map(|settings| cluster::Cluster::new(settings.node_id.clone(), &source).map(Arc::new))
        .transpose()?;
    let mut gateway = tokio::task::spawn_blocking(move || {
        gateway::Gateway::new(config).map_err(|error| error.to_string())
    })
    .await??;
    gateway.telemetry = gateway
        .config
        .telemetry
        .as_ref()
        .and_then(|config| config.otlp.as_ref())
        .map(telemetry::Exporter::start)
        .transpose()?;
    gateway
        .routing
        .set_initial_revision(admin_state::revision(source.as_bytes()));
    gateway.set_initial_catalog_revision(admin_state::revision(source.as_bytes()));
    gateway.cluster = node;
    if gateway.management.is_some() {
        gateway.admin_state = Some(admin_state::AdminState::new(path.clone(), &source));
    }
    let state = Arc::new(gateway);
    state.claim_usage_authority().await?;
    if let (Some(relay), Some(store)) = (state.relay.as_ref(), state.usage.as_ref()) {
        relay.refresh(store).await?;
        relay.refresh_directory(store).await?;
        if state.local_auth.is_some() {
            relay.prepare_setup(store).await?;
        } else {
            tracing::warn!(
                event = "relay_setup_unavailable",
                "relay site accounts need [local_auth]; the admin console accepts admin keys only"
            );
        }
    }
    #[cfg(unix)]
    let reload = start_reload(Arc::clone(&state), path)?;
    let listener = TcpListener::bind(addr).await?;
    let address = listener.local_addr()?;
    tracing::info!(event="listening", %address);
    if let Some(mode) = desktop_mode {
        desktop::launch(mode, address);
    }
    let probes = tokio::spawn(probe::run(Arc::clone(&state)));
    let business_watch = tokio::spawn(business_mcp::watch(Arc::clone(&state)));
    let bill_feeds = tokio::spawn(provider_bill_feeds::run(Arc::clone(&state)));
    let relay_settings = tokio::spawn(relay::run(Arc::clone(&state)));
    let deployment_jobs = state
        .deployment_jobs
        .as_ref()
        .map(|_| tokio::spawn(deployment_http::run_jobs(Arc::clone(&state))));
    let usage = state.usage.clone();
    let distributed = state.distributed_traffic.clone();
    let realtime_tasks = state.realtime_tasks.clone();
    let telemetry = state.telemetry.clone();
    let realtime_shutdown = state.realtime_cancel.clone();
    let heartbeat = state
        .cluster
        .as_ref()
        .zip(distributed.as_ref())
        .map(|(node, shared)| {
            tokio::spawn(Arc::clone(node).run(Arc::clone(shared), realtime_shutdown.clone()))
        });
    let shutdown_tasks = realtime_tasks.clone();
    let app = Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/portal", get(portal_http::serve))
        .route("/portal/", get(portal_http::serve))
        .route("/portal/announcements", get(portal_http::announcements))
        .route(
            "/portal/announcements/{id}/read",
            post(portal_http::mark_announcement_read),
        )
        .route("/portal/announcements/embed", get(portal_http::embed))
        .route("/portal/portal.css", get(portal_http::serve))
        .route("/portal/portal.js", get(portal_http::serve))
        .route("/readyz", get(gateway::ready))
        .route("/admin", get(admin_http::console))
        .route("/admin/mcp", get(admin_mcp::get).post(admin_mcp::post))
        .route(
            "/mcp",
            get(business_mcp::get)
                .post(business_mcp::post)
                .delete(business_mcp::delete),
        )
        .route("/admin/v1/business-mcp", get(business_mcp::status))
        .route("/admin/v1/business-mcp/calls", get(business_mcp::calls))
        .route(
            "/.well-known/oauth-protected-resource/admin/mcp",
            get(admin_mcp::metadata),
        )
        .route("/admin/", get(admin_http::console))
        .route("/admin/console.css", get(admin_http::console))
        .route("/admin/console.js", get(admin_http::console))
        .route("/admin/v1/status", get(admin_http::status))
        .route("/admin/v1/cluster", get(admin_http::cluster))
        .route(
            "/admin/v1/cluster/desired-revision",
            post(admin_http::desired_revision),
        )
        .route("/admin/v1/metrics", get(admin_http::metrics))
        .route("/admin/v1/usage", get(admin_http::usage))
        .route("/admin/v1/usage/pending", get(admin_http::pending_usage))
        .route("/admin/v1/model-deployments", get(deployment_http::list))
        .route(
            "/admin/v1/model-deployments/{id}/{action}",
            get(deployment_http::get).post(deployment_http::post),
        )
        .route(
            "/admin/v1/model-deployments/{id}/{action}/jobs",
            post(deployment_http::enqueue),
        )
        .route(
            "/admin/v1/deployment-jobs/{id}",
            get(deployment_http::job_status),
        )
        .route(
            "/admin/v1/deployment-jobs/{id}/resolve",
            post(deployment_http::resolve_job),
        )
        .route("/admin/v1/extensions", get(extension_http::list))
        .route("/admin/v1/extensions/{id}", get(extension_http::view))
        .route(
            "/admin/v1/extensions/{id}/versions/{version}",
            put(extension_http::install),
        )
        .route(
            "/admin/v1/extensions/{id}/activate",
            post(extension_http::activate),
        )
        .route(
            "/admin/v1/extensions/{id}/rollback",
            post(extension_http::rollback),
        )
        .route(
            "/admin/v1/extensions/{id}/invoke",
            post(extension_http::invoke),
        )
        .route("/admin/v1/wallet", get(wallet_http::admin_wallet))
        .route("/admin/v1/wallet/vouchers", post(voucher_http::create))
        .route("/admin/v1/wallet/vouchers/{id}", get(voucher_http::view))
        .route(
            "/admin/v1/wallet/vouchers/{id}/revoke",
            post(voucher_http::revoke),
        )
        .route(
            "/admin/v1/wallet/orders/{id}/refunds",
            post(stripe_http::create_refund),
        )
        .route(
            "/admin/v1/wallet/orders/{id}/refunds/{refund_id}",
            get(stripe_http::refund),
        )
        .route(
            "/admin/v1/wallet/adjustments",
            post(wallet_http::adjustment),
        )
        .route("/admin/v1/config/preview", post(admin_http::preview))
        .route("/admin/v1/config/apply", post(admin_http::apply))
        .route("/admin/v1/config/stage", post(admin_http::stage))
        .route("/admin/v1/config/rollback", post(admin_http::rollback))
        .route("/v1/models", get(gateway::models))
        .route("/v1/marketplace", get(marketplace_http::list))
        .route(
            "/v1/settings",
            get(settings_http::get).put(settings_http::put),
        )
        .route("/v1/usage", get(usage_http::list))
        .route("/v1/wallet", get(wallet_http::wallet))
        .route("/v1/wallet/check-in", post(wallet_http::check_in))
        .route("/v1/wallet/referrals", get(referral_http::status))
        .route("/v1/wallet/referrals/code", post(referral_http::issue))
        .route("/v1/wallet/referrals/bind", post(referral_http::bind))
        .route("/v1/wallet/redeem", post(voucher_http::redeem))
        .route(
            "/v1/subscriptions",
            get(subscription_http::list).post(subscription_http::purchase),
        )
        .route("/v1/wallet/orders", post(stripe_http::create))
        .route("/v1/wallet/orders/{id}", get(stripe_http::order))
        .route("/webhooks/stripe", post(stripe_http::webhook))
        .route("/v1/usage/export", get(usage_http::export))
        .route("/v1/usage/budget", get(budget_http::snapshot))
        .route("/admin/usage/reconciliations", post(budget_http::reconcile))
        .route("/v1/chat/completions", post(gateway::chat))
        .route("/v1/realtime", get(gateway::realtime::upgrade))
        .route("/v1/embeddings", post(gateway::embeddings))
        .route("/v1/moderations", post(gateway::moderations))
        .route("/v1/rerank", post(gateway::rerank))
        .route("/v2/rerank", post(gateway::rerank))
        .route("/v1/images/generations", post(gateway::image_generate))
        .route("/v1/images/edits", post(gateway::image_edit))
        .route("/v1/audio/transcriptions", post(gateway::transcribe))
        .route("/v1/audio/translations", post(gateway::translate_audio))
        .route("/v1/audio/speech", post(gateway::speech))
        .route("/v1/media/jobs", post(gateway::job_create))
        .route(
            "/v1/media/jobs/{job_id}",
            get(gateway::job_get).delete(gateway::job_delete),
        )
        .route(
            "/v1/media/jobs/{job_id}/artifact",
            get(gateway::job_artifact),
        )
        .route("/v1/media/jobs/{job_id}/content", get(gateway::job_content))
        .route(
            "/v1/media/jobs/{job_id}/artifact/retain",
            post(gateway::job_retain),
        )
        .route(
            "/v1/responses",
            get(gateway::responses_socket::upgrade).post(gateway::responses),
        )
        .route("/v1/responses/input_tokens", post(gateway::responses_count))
        .route(
            "/v1/responses/{response_id}",
            get(gateway::response_get).delete(gateway::response_delete),
        )
        .route("/v1/messages", post(gateway::messages))
        .route("/v1/messages/count_tokens", post(gateway::messages_count))
        .route("/v1/systemone", post(gateway::system_one))
        .route("/v1/bedrock/converse", post(gateway::bedrock_converse))
        .route(
            "/v1/bedrock/model/{model}/invoke",
            post(gateway::bedrock_invoke),
        )
        .route(
            "/v1/bedrock/model/{model}/invoke-with-response-stream",
            post(gateway::bedrock_invoke_stream),
        )
        .route(
            "/v1/bedrock/converse-stream",
            post(gateway::bedrock_converse_stream),
        )
        .route(
            "/v1/bedrock/count-tokens",
            post(gateway::bedrock_count_tokens),
        )
        .route("/v1beta/models/{model_action}", post(gateway::gemini))
        .route(
            "/v1beta/cachedContents",
            get(gateway::cache::list).post(gateway::cache::create),
        )
        .route(
            "/v1beta/cachedContents/{id}",
            get(gateway::cache::get_cache)
                .patch(gateway::cache::update)
                .delete(gateway::cache::delete),
        );
    let app = identity_http::routes(app);
    let app = oidc_http::routes(app);
    let app = local_auth_http::routes(app);
    let app = relay::http::routes(app);
    let app = member_keys_http::routes(app);
    let app = team_members_http::routes(app);
    let mut app = provider_bills_http::routes(app).layer(axum::middleware::from_fn_with_state(
        Arc::clone(&state),
        relay::admin_session::middleware,
    ));
    if state.uses_shared_usage() {
        app = app.layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            gateway::require_shared_usage,
        ));
    }
    let app = app
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            network::middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            audit::trace_middleware,
        ))
        .with_state(state);
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown().await;
        realtime_shutdown.cancel();
        shutdown_tasks.close();
        probes.abort();
        business_watch.abort();
        bill_feeds.abort();
        relay_settings.abort();
        #[cfg(unix)]
        reload.abort();
    })
    .await?;
    if let Some(worker) = deployment_jobs {
        worker.await?;
    }
    realtime_tasks.wait().await;
    if let Some(telemetry) = telemetry {
        telemetry.shutdown().await;
    }
    if let Some(heartbeat) = heartbeat {
        let _ = heartbeat.await;
    }
    if let Some(shared) = distributed {
        shared.flush().await;
    }
    if let Some(store) = usage {
        store
            .flush()
            .await
            .map_err(|_| "could not flush usage store")?;
    }
    Ok(())
}

async fn run_maintenance(
    config_path: &std::path::Path,
    args: &[std::ffi::OsString],
) -> Result<bool, String> {
    use std::path::Path;
    let usage = "usage: sluice [serve | desktop [--no-open] | migrate-usage-postgres <sqlite-snapshot> | migrate-resource-postgres <kind> <sqlite-snapshot> | backup <new-dir> | backup-resources <new-dir> | restore <snapshot-dir> <new-dir> | oauth-import <upstream> <account> | oauth-authorize <upstream> <account>]";
    let (operation, databases) = match args {
        [] => return Ok(false),
        [command] if command == "serve" => return Ok(false),
        [command] if command == "--help" || command == "-h" => {
            println!("{usage}");
            return Ok(true);
        }
        [command, upstream, account]
            if command == "oauth-import" || command == "oauth-authorize" =>
        {
            let config = parse_config(&read_config_source(config_path)?)?;
            let (upstream, account) = upstream
                .to_str()
                .zip(account.to_str())
                .ok_or("invalid OAuth account identifier")?;
            let spec = config
                .upstreams
                .get(upstream)
                .and_then(|provider| provider.accounts.get(account))
                .ok_or("OAuth account not found")?;
            let operation = if command == "oauth-import" {
                credential::import::import(spec, std::io::stdin().lock())?;
                "oauth_import"
            } else {
                credential::authorize::run(spec, config.egress.as_ref()).await?;
                "oauth_authorize"
            };
            println!(
                "{}",
                serde_json::json!({"operation":operation,"upstream":upstream,"account":account})
            );
            return Ok(true);
        }
        [command, source] if command == "migrate-usage-postgres" => {
            let config = parse_config(&read_config_source(config_path)?)?;
            let usage = config
                .usage
                .filter(usage_store::UsageConfig::postgres_enabled)
                .ok_or("migration requires the PostgreSQL usage backend")?;
            let source = std::path::PathBuf::from(source);
            let rows =
                tokio::task::spawn_blocking(move || usage_store::import_postgres(&usage, &source))
                    .await
                    .map_err(|_| "PostgreSQL migration worker unavailable")??;
            println!(
                "{}",
                serde_json::json!({"operation":"migrate_usage_postgres","rows":rows})
            );
            return Ok(true);
        }
        [command, kind, source] if command == "migrate-resource-postgres" => {
            let config = parse_config(&read_config_source(config_path)?)?;
            let kind = kind.to_str().ok_or("invalid resource kind")?;
            let enabled = match kind {
                "responses" => config
                    .response_store
                    .as_ref()
                    .is_some_and(|store| store.shared_postgres),
                "gemini-cache" => config
                    .gemini_cache
                    .as_ref()
                    .is_some_and(|store| store.shared_postgres),
                "media-jobs" => config
                    .media_jobs
                    .as_ref()
                    .is_some_and(|store| store.shared_postgres),
                _ => return Err("invalid resource kind".into()),
            };
            if !enabled {
                return Err("resource import requires its shared PostgreSQL configuration".into());
            }
            let usage = config
                .usage
                .filter(usage_store::UsageConfig::postgres_enabled)
                .ok_or("resource import requires the PostgreSQL usage backend")?;
            let kind = kind.to_owned();
            let source = std::path::PathBuf::from(source);
            let rows = tokio::task::spawn_blocking(move || {
                usage_store::import_resource_postgres(&usage, &kind, &source)
            })
            .await
            .map_err(|_| "PostgreSQL resource migration worker unavailable")??;
            println!(
                "{}",
                serde_json::json!({"operation":"migrate_resource_postgres","rows":rows})
            );
            return Ok(true);
        }
        [command, destination] if command == "backup-resources" => {
            let config: Config = toml::from_str(&read_config_source(config_path)?)
                .map_err(|_| "invalid configuration for resource backup".to_owned())?;
            (
                "backup_resources",
                backup::backup_resources(&config, Path::new(destination))?,
            )
        }
        [command, destination] if command == "backup" => {
            let config: Config = toml::from_str(&read_config_source(config_path)?)
                .map_err(|_| "invalid configuration for backup".to_owned())?;
            ("backup", backup::backup(&config, Path::new(destination))?)
        }
        [command, source, destination] if command == "restore" => (
            "restore",
            backup::restore(Path::new(source), Path::new(destination))?,
        ),
        _ => return Err(usage.to_owned()),
    };
    println!(
        "{}",
        serde_json::json!({"operation":operation,"databases":databases})
    );
    Ok(true)
}

fn read_config_source(path: &std::path::Path) -> Result<String, String> {
    fs::read_to_string(path).map_err(|_| "could not read SLUICE_CONFIG".to_owned())
}

fn parse_config(input: &str) -> Result<Config, String> {
    let mut config: Config = toml::from_str(input).map_err(|err: toml::de::Error| {
        format!("invalid TOML configuration at bytes {:?}", err.span())
    })?;
    config.resolve_probe_templates()?;
    config.validate(|name| env::var(name).is_ok_and(|value| !value.trim().is_empty()))?;
    Ok(config)
}

#[cfg(unix)]
fn start_reload(
    g: Arc<gateway::Gateway>,
    path: std::path::PathBuf,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    Ok(tokio::spawn(async move {
        while signal.recv().await.is_some() {
            let g = Arc::clone(&g);
            let path = path.clone();
            let result = tokio::task::spawn_blocking(move || {
                if let Some(state) = &g.admin_state {
                    return state.reload(&g);
                }
                let source = read_config_source(&path)?;
                let _guard = g
                    .catalog_publish_lock
                    .lock()
                    .map_err(|_| "catalog lock unavailable".to_string())?;
                let config = parse_config(&source)?;
                if !g
                    .catalog()
                    .config
                    .same_outside_accounts_and_catalog(&config)
                {
                    return Err("non-account configuration changed; restart required".to_string());
                }
                let revision = admin_state::revision(source.as_bytes());
                let prepared = g
                    .routing
                    .prepare_accounts(&config)?
                    .revision(revision.clone());
                let catalog = g.prepare_catalog(config, revision)?;
                g.routing.apply_accounts(prepared);
                g.publish_catalog(catalog);
                if let Some(cluster) = &g.cluster {
                    cluster.applied(&source);
                }
                Ok(())
            })
            .await;
            match result {
                Ok(Ok(())) => tracing::info!(event = "accounts_reloaded"),
                Ok(Err(reason)) => tracing::warn!(event="accounts_reload_failed",%reason),
                Err(_) => {
                    tracing::error!(event = "accounts_reload_failed", reason = "worker failed")
                }
            }
        }
    }))
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("register SIGTERM");
        tokio::select! { _ = term.recv() => (), _ = tokio::signal::ctrl_c() => () }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
