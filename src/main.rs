use conveyor::{api, config::Config, db, demo, schedule, worker::{Worker, WorkerConfig}};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let cfg = Config::from_env();
    let pool = db::connect(&cfg.database_url, cfg.max_connections).await?;
    tracing::info!("migrations applied");

    if cfg.workers > 0 {
        let wcfg = WorkerConfig {
            concurrency: cfg.workers,
            lease: std::time::Duration::from_millis(cfg.lease_ms),
            ..Default::default()
        };
        tokio::spawn(schedule::run(pool.clone(), std::time::Duration::from_secs(1)));
        tokio::spawn(Worker::new(pool.clone(), demo::registry(), wcfg).run());
    }

    let app = api::router(pool);
    let listener = tokio::net::TcpListener::bind(&cfg.addr).await?;
    tracing::info!(addr = %cfg.addr, "listening");
    axum::serve(listener, app).await?;
    Ok(())
}
