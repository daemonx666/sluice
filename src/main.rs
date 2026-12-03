mod audit;
mod auth;
mod capabilities;
mod config;
mod gateway;
mod routing;
mod routing_policy;
mod stream;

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
    let input = fs::read_to_string(&path)
        .map_err(|err| format!("could not read configuration {path:?}: {err}"))?;
    let config: Config = toml::from_str(&input).map_err(|err: toml::de::Error| {
        format!("invalid TOML configuration at bytes {:?}", err.span())
    })?;
    config.validate(|name| env::var(name).is_ok_and(|value| !value.trim().is_empty()))?;
    let addr = config.listen;
    let state = Arc::new(gateway::Gateway::new(config)?);
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(event="listening", address=%listener.local_addr()?);
    let app = Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/v1/models", get(gateway::models))
        .route("/v1/chat/completions", post(gateway::chat))
        .with_state(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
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
