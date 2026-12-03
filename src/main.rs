mod config;

use axum::{Router, http::StatusCode, routing::get};
use config::Config;
use std::{env, error::Error, fs};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let path = env::var_os("SLUICE_CONFIG").unwrap_or_else(|| "sluice.toml".into());
    let input = fs::read_to_string(&path)
        .map_err(|err| format!("could not read configuration {path:?}: {err}"))?;
    let config: Config = toml::from_str(&input)
        .map_err(|err: toml::de::Error| format!("invalid TOML configuration: {}", err.message()))?;
    config.validate(|name| env::var(name).is_ok_and(|value| !value.trim().is_empty()))?;
    let listener = TcpListener::bind(config.listen).await?;
    eprintln!(
        "sluice listening on {} with {} model aliases and {} upstreams",
        listener.local_addr()?,
        config.models.len(),
        config.upstreams.len()
    );
    let app = Router::new().route("/healthz", get(|| async { StatusCode::OK }));
    axum::serve(listener, app).await?;
    Ok(())
}
