use axum::{routing::get, Router};
use conveyor::{config::Config, db};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let cfg = Config::from_env();
    let pool = db::connect(&cfg.database_url, cfg.max_connections).await?;
    tracing::info!("migrations applied");

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .with_state(pool);

    let listener = tokio::net::TcpListener::bind(&cfg.addr).await?;
    tracing::info!(addr = %cfg.addr, "listening");
    axum::serve(listener, app).await?;
    Ok(())
}
