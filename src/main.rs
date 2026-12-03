mod audit;
mod auth;
mod bridge;
mod budget_http;
mod capabilities;
mod config;
mod credential;
mod gateway;
mod pricing;
mod probe;
mod protocol;
mod response_context;
mod response_store;
mod routing;
mod routing_policy;
mod stream;
mod traffic;
mod usage_http;
mod usage_store;

use axum::{
    Router,
    http::StatusCode,
    routing::{get, post},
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
    let config = read_config(&path)?;
    let addr = config.listen;
    let state = Arc::new(gateway::Gateway::new(config)?);
    #[cfg(unix)]
    let reload = start_reload(Arc::clone(&state), path)?;
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(event="listening", address=%listener.local_addr()?);
    let probes = tokio::spawn(probe::run(Arc::clone(&state)));
    let usage = state.usage.clone();
    let app = Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/v1/models", get(gateway::models))
        .route("/v1/usage", get(usage_http::list))
        .route("/v1/usage/export", get(usage_http::export))
        .route("/v1/usage/budget", get(budget_http::snapshot))
        .route("/admin/usage/reconciliations", post(budget_http::reconcile))
        .route("/v1/chat/completions", post(gateway::chat))
        .route("/v1/responses", post(gateway::responses))
        .route("/v1/responses/input_tokens", post(gateway::responses_count))
        .route(
            "/v1/responses/{response_id}",
            get(gateway::response_get).delete(gateway::response_delete),
        )
        .route("/v1/messages", post(gateway::messages))
        .route("/v1/messages/count_tokens", post(gateway::messages_count))
        .route("/v1beta/models/{model_action}", post(gateway::gemini))
        .with_state(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown().await;
            probes.abort();
            #[cfg(unix)]
            reload.abort();
        })
        .await?;
    if let Some(store) = usage {
        store
            .flush()
            .await
            .map_err(|_| "could not flush usage store")?;
    }
    Ok(())
}

fn read_config(path: &std::path::Path) -> Result<Config, String> {
    let input = fs::read_to_string(path).map_err(|_| "could not read SLUICE_CONFIG".to_owned())?;
    let config: Config = toml::from_str(&input).map_err(|err: toml::de::Error| {
        format!("invalid TOML configuration at bytes {:?}", err.span())
    })?;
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
                let config = read_config(&path)?;
                if !g.config.same_non_account_config(&config) {
                    return Err("non-account configuration changed; restart required".to_string());
                }
                g.routing.reload_accounts(&config)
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
