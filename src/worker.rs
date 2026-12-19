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

pub type HandlerResult = Result<(), String>;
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
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            id: format!("worker-{}", &uuid::Uuid::new_v4().to_string()[..8]),
            queues: vec!["default".into()],
            concurrency: 8,
            poll_interval: Duration::from_millis(500),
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
                tokio::spawn(async move {
                    execute(&pool, &registry, job).await;
                    drop(permit);
                });
            }
        }
    }
}

async fn execute(pool: &PgPool, registry: &Registry, job: Job) {
    let id = job.id;
    let kind = job.kind.clone();
    let result = match registry.get(&kind) {
        None => Err(format!("no handler registered for kind '{kind}'")),
        // run the handler in its own task so a panic shows up as a JoinError
        // instead of taking the worker down with it
        Some(h) => match tokio::spawn(h(JobCtx { job })).await {
            Ok(r) => r,
            Err(e) if e.is_panic() => Err("handler panicked".into()),
            Err(e) => Err(format!("handler task failed: {e}")),
        },
    };
    let outcome = match &result {
        Ok(()) => store::complete(pool, id).await,
        Err(msg) => store::fail(pool, id, msg).await,
    };
    match (result, outcome) {
        (_, Err(e)) => tracing::error!(%id, error = %e, "could not record job outcome"),
        (Ok(()), _) => tracing::debug!(%id, %kind, "job succeeded"),
        (Err(msg), _) => tracing::info!(%id, %kind, error = %msg, "job failed"),
    }
}
