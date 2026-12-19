use conveyor::{
    api,
    config::Config,
    db, demo, retention, schedule, store, telemetry,
    worker::{Worker, WorkerConfig},
};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let telemetry = telemetry::init("conveyor")?;

    let cfg = Config::from_env()?;
    let pool = db::connect(&cfg.database_url, cfg.max_connections).await?;
    tracing::info!("migrations applied");

    let shutdown = CancellationToken::new();
    tokio::spawn(wait_for_signal(shutdown.clone()));

    // one worker per queue so a flood on one queue can't starve the others
    let mut workers = Vec::new();
    for (queue, concurrency) in &cfg.queues {
        let wcfg = WorkerConfig {
            id: format!("{}-{}-{}", hostname(), queue, std::process::id()),
            queue: queue.clone(),
            concurrency: *concurrency,
            lease: cfg.lease,
            batch_completions: cfg.batch_completions,
            ..Default::default()
        };
        let w = Worker::new(pool.clone(), demo::registry(), wcfg);
        workers.push(tokio::spawn(w.run(shutdown.clone(), cfg.drain)));
    }
    if !cfg.queues.is_empty() {
        tokio::spawn(schedule::run(pool.clone(), Duration::from_secs(1)));
        tokio::spawn(retention::run(
            pool.clone(),
            cfg.retention,
            Duration::from_secs(60),
        ));
    }

    tokio::spawn(store::sample_depth(pool.clone(), Duration::from_secs(5)));

    let app = api::router(pool.clone(), telemetry.metrics.clone());
    let listener = tokio::net::TcpListener::bind(&cfg.addr).await?;
    tracing::info!(addr = %cfg.addr, "listening");
    let stop = shutdown.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move { stop.cancelled().await })
        .await?;

    for w in workers {
        let _ = w.await;
    }
    pool.close().await;
    telemetry.shutdown();
    tracing::info!("bye");
    Ok(())
}

async fn wait_for_signal(token: CancellationToken) {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    let term = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("sigterm handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
    tracing::info!("shutting down");
    token.cancel();
}

fn hostname() -> String {
    std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into())
}
