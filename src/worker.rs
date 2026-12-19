use crate::backoff::Backoff;
use crate::job::Job;
use crate::store;
use futures::future::BoxFuture;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

/// what a handler gets: the job row as it was claimed.
#[derive(Clone)]
pub struct JobCtx {
    pub job: Job,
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
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            id: format!("worker-{}", &uuid::Uuid::new_v4().to_string()[..8]),
            queues: vec!["default".into()],
            concurrency: 8,
            poll_interval: Duration::from_millis(500),
            backoff: Backoff::default(),
        }
    }
}

pub struct Worker {
    pool: PgPool,
    registry: Arc<Registry>,
    cfg: WorkerConfig,
}

impl Worker {
    pub fn new(pool: PgPool, registry: Registry, cfg: WorkerConfig) -> Self {
        Self { pool, registry: Arc::new(registry), cfg }
    }

    pub async fn run(self) {
        let slots = Arc::new(Semaphore::new(self.cfg.concurrency));
        tracing::info!(worker = %self.cfg.id, queues = ?self.cfg.queues, "worker started");
        loop {
            // only claim as many jobs as we have free slots, otherwise jobs sit
            // locked to us while some other worker is idle
            let free = slots.available_permits();
            if free == 0 {
                tokio::time::sleep(self.cfg.poll_interval).await;
                continue;
            }
            let jobs = match store::claim(&self.pool, &self.cfg.queues, &self.cfg.id, free as i64).await {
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
                let backoff = self.cfg.backoff;
                tokio::spawn(async move {
                    execute(&pool, &registry, backoff, job).await;
                    drop(permit);
                });
            }
        }
    }
}

async fn execute(pool: &PgPool, registry: &Registry, backoff: Backoff, job: Job) {
    let id = job.id;
    let kind = job.kind.clone();
    let attempts = job.attempts;
    let result = match registry.get(&kind) {
        // retrying won't make a handler appear
        None => Err(JobError::permanent(format!("no handler registered for kind '{kind}'"))),
        // run the handler in its own task so a panic shows up as a JoinError
        // instead of taking the worker down with it
        Some(h) => match tokio::spawn(h(JobCtx { job })).await {
            Ok(r) => r,
            Err(e) if e.is_panic() => Err("handler panicked".into()),
            Err(e) => Err(format!("handler task failed: {e}").into()),
        },
    };
    let outcome = match &result {
        Ok(()) => store::complete(pool, id).await,
        Err(err) => {
            let delay = err.retry.then(|| backoff.delay(attempts));
            store::fail(pool, id, &err.message, delay).await
        }
    };
    match (result, outcome) {
        (_, Err(e)) => tracing::error!(%id, error = %e, "could not record job outcome"),
        (Ok(()), _) => tracing::debug!(%id, %kind, "job succeeded"),
        (Err(err), _) => tracing::info!(%id, %kind, attempts, error = %err.message, retry = err.retry, "job failed"),
    }
}
