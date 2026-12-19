use crate::backoff::Backoff;
use crate::job::Job;
use crate::store;
use futures::future::BoxFuture;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// what a handler gets: the job row as it was claimed, plus a token that fires
/// if we lose the lease. a long handler should check it and stop early,
/// because whatever it does after that point won't be recorded anyway.
#[derive(Clone)]
pub struct JobCtx {
    pub job: Job,
    pub lease_lost: CancellationToken,
}

/// a failed job is retried unless the handler says it's pointless
/// (bad payload, the thing it was meant to touch is gone, ...).
#[derive(Debug, Clone)]
pub struct JobError {
    pub message: String,
    pub retry: bool,
}

impl JobError {
    pub fn permanent(message: impl Into<String>) -> Self {
        Self { message: message.into(), retry: false }
    }
}

impl From<String> for JobError {
    fn from(message: String) -> Self {
        Self { message, retry: true }
    }
}

impl From<&str> for JobError {
    fn from(message: &str) -> Self {
        message.to_string().into()
    }
}

pub type HandlerResult = Result<(), JobError>;
type HandlerFn = Arc<dyn Fn(JobCtx) -> BoxFuture<'static, HandlerResult> + Send + Sync>;

#[derive(Clone, Default)]
pub struct Registry {
    handlers: HashMap<String, HandlerFn>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<F, Fut>(mut self, kind: &str, f: F) -> Self
    where
        F: Fn(JobCtx) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = HandlerResult> + Send + 'static,
    {
        self.handlers
            .insert(kind.to_string(), Arc::new(move |ctx| Box::pin(f(ctx))));
        self
    }

    fn get(&self, kind: &str) -> Option<HandlerFn> {
        self.handlers.get(kind).cloned()
    }
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub id: String,
    pub queues: Vec<String>,
    pub concurrency: usize,
    pub poll_interval: Duration,
    pub backoff: Backoff,
    /// how long a claim is good for without a heartbeat
    pub lease: Duration,
    pub reap_interval: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            id: format!("worker-{}", &uuid::Uuid::new_v4().to_string()[..8]),
            queues: vec!["default".into()],
            concurrency: 8,
            poll_interval: Duration::from_millis(500),
            backoff: Backoff::default(),
            lease: Duration::from_secs(30),
            reap_interval: Duration::from_secs(5),
        }
    }
}

pub struct Worker {
    pool: PgPool,
    registry: Arc<Registry>,
    cfg: Arc<WorkerConfig>,
}

impl Worker {
    pub fn new(pool: PgPool, registry: Registry, cfg: WorkerConfig) -> Self {
        Self { pool, registry: Arc::new(registry), cfg: Arc::new(cfg) }
    }

    pub async fn run(self) {
        let slots = Arc::new(Semaphore::new(self.cfg.concurrency));
        tracing::info!(worker = %self.cfg.id, queues = ?self.cfg.queues, "worker started");
        tokio::spawn(reaper(self.pool.clone(), self.cfg.reap_interval));
        loop {
            // only claim as many jobs as we have free slots, otherwise jobs sit
            // locked to us while some other worker is idle
            let free = slots.available_permits();
            if free == 0 {
                tokio::time::sleep(self.cfg.poll_interval).await;
                continue;
            }
            let claimed =
                store::claim(&self.pool, &self.cfg.queues, &self.cfg.id, free as i64, self.cfg.lease).await;
            let jobs = match claimed {
                Ok(j) => j,
                Err(e) => {
                    tracing::warn!(error = %e, "claim failed");
                    tokio::time::sleep(self.cfg.poll_interval).await;
                    continue;
                }
            };
            if jobs.is_empty() {
                tokio::time::sleep(self.cfg.poll_interval).await;
                continue;
            }
            for job in jobs {
                let permit = slots.clone().acquire_owned().await.expect("semaphore closed");
                let pool = self.pool.clone();
                let registry = self.registry.clone();
                let cfg = self.cfg.clone();
                tokio::spawn(async move {
                    execute(&pool, &registry, &cfg, job).await;
                    drop(permit);
                });
            }
        }
    }
}

/// every worker runs one of these. the update is a single statement, so it
/// doesn't matter that several processes reap at once.
async fn reaper(pool: PgPool, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        match store::reap_expired(&pool).await {
            Ok(0) => {}
            Ok(n) => tracing::warn!(jobs = n, "requeued jobs with expired leases"),
            Err(e) => tracing::warn!(error = %e, "reaper failed"),
        }
    }
}

/// keeps the lease alive while the handler runs. heartbeats at a third of the
/// lease so one slow round trip doesn't cost us the job.
async fn heartbeat(pool: PgPool, id: uuid::Uuid, lease: uuid::Uuid, ttl: Duration, lost: CancellationToken) {
    let mut tick = tokio::time::interval(ttl / 3);
    tick.tick().await;
    loop {
        tick.tick().await;
        match store::heartbeat(&pool, id, lease, ttl).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(%id, "lost lease, telling handler to stop");
                lost.cancel();
                return;
            }
            // a blip talking to postgres isn't a lost lease yet; keep trying
            // until the lease actually runs out
            Err(e) => tracing::warn!(%id, error = %e, "heartbeat failed"),
        }
    }
}

async fn execute(pool: &PgPool, registry: &Registry, cfg: &WorkerConfig, job: Job) {
    let id = job.id;
    let kind = job.kind.clone();
    let attempts = job.attempts;
    let Some(lease) = job.lease_id else {
        tracing::error!(%id, "claimed job has no lease id");
        return;
    };
    let lost = CancellationToken::new();
    let beat = tokio::spawn(heartbeat(pool.clone(), id, lease, cfg.lease, lost.clone()));

    let result = match registry.get(&kind) {
        // retrying won't make a handler appear
        None => Err(JobError::permanent(format!("no handler registered for kind '{kind}'"))),
        // run the handler in its own task so a panic shows up as a JoinError
        // instead of taking the worker down with it
        Some(h) => match tokio::spawn(h(JobCtx { job, lease_lost: lost.clone() })).await {
            Ok(r) => r,
            Err(e) if e.is_panic() => Err("handler panicked".into()),
            Err(e) => Err(format!("handler task failed: {e}").into()),
        },
    };
    beat.abort();

    let outcome = match &result {
        Ok(()) => store::complete(pool, id, lease).await,
        Err(err) => {
            let delay = err.retry.then(|| cfg.backoff.delay(attempts));
            store::fail(pool, id, lease, &err.message, delay).await
        }
    };
    match (result, outcome) {
        (_, Err(e)) => tracing::error!(%id, error = %e, "could not record job outcome"),
        (_, Ok(false)) => tracing::warn!(%id, %kind, "finished after losing the lease, result dropped"),
        (Ok(()), _) => tracing::debug!(%id, %kind, "job succeeded"),
        (Err(err), _) => {
            tracing::info!(%id, %kind, attempts, error = %err.message, retry = err.retry, "job failed")
        }
    }
}
