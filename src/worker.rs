use crate::backoff::Backoff;
use crate::job::Job;
use crate::store;
use futures::future::BoxFuture;
use sqlx::postgres::PgListener;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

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
        Self {
            message: message.into(),
            retry: false,
        }
    }
}

impl From<String> for JobError {
    fn from(message: String) -> Self {
        Self {
            message,
            retry: true,
        }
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
    pub queue: String,
    pub concurrency: usize,
    pub poll_interval: Duration,
    pub backoff: Backoff,
    /// how long a claim is good for without a heartbeat
    pub lease: Duration,
    pub reap_interval: Duration,
    /// how long a busy worker waits to batch up claims
    pub claim_linger: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            id: format!("worker-{}", &uuid::Uuid::new_v4().to_string()[..8]),
            queue: "default".into(),
            concurrency: 8,
            poll_interval: Duration::from_secs(2),
            backoff: Backoff::default(),
            lease: Duration::from_secs(30),
            reap_interval: Duration::from_secs(5),
            claim_linger: Duration::from_millis(5),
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
        Self {
            pool,
            registry: Arc::new(registry),
            cfg: Arc::new(cfg),
        }
    }

    /// runs until `shutdown` fires, then stops claiming and gives in-flight
    /// jobs up to `drain` to finish. anything still running after that is
    /// handed back to the queue so another worker can pick it up right away
    /// instead of waiting for the lease to run out.
    pub async fn run(self, shutdown: CancellationToken, drain: Duration) {
        let slots = Arc::new(Semaphore::new(self.cfg.concurrency));
        let wake = Arc::new(Notify::new());
        let mut inflight = JoinSet::new();
        tracing::info!(worker = %self.cfg.id, queue = %self.cfg.queue, "worker started");

        // background helpers live exactly as long as this worker
        let _reaper = AbortOnDrop(tokio::spawn(reaper(
            self.pool.clone(),
            self.cfg.reap_interval,
        )));
        let _listen = AbortOnDrop(tokio::spawn(listen(
            self.pool.clone(),
            self.cfg.queue.clone(),
            wake.clone(),
        )));

        while !shutdown.is_cancelled() {
            // reap finished tasks so the set doesn't grow forever
            while inflight.try_join_next().is_some() {}

            // claiming is one round trip no matter how many rows it returns.
            // under load, slots free up one at a time, and claiming each one
            // on its own makes this loop the bottleneck. so when we're busy
            // and only a couple of slots are open, wait a moment and claim
            // them together. an idle worker still claims straight away.
            let mut free = slots.available_permits();
            let batch = (self.cfg.concurrency / 4).max(1);
            if free > 0 && free < batch && !inflight.is_empty() {
                tokio::select! {
                    _ = tokio::time::sleep(self.cfg.claim_linger) => {}
                    _ = shutdown.cancelled() => {}
                }
                while inflight.try_join_next().is_some() {}
                free = slots.available_permits();
            }
            let mut claimed = 0;
            if free > 0 {
                let res = store::claim(
                    &self.pool,
                    &self.cfg.queue,
                    &self.cfg.id,
                    free as i64,
                    self.cfg.lease,
                )
                .await;
                match res {
                    Ok(jobs) => {
                        claimed = jobs.len();
                        for job in jobs {
                            let permit = slots
                                .clone()
                                .acquire_owned()
                                .await
                                .expect("semaphore closed");
                            let (pool, registry, cfg, wake) = (
                                self.pool.clone(),
                                self.registry.clone(),
                                self.cfg.clone(),
                                wake.clone(),
                            );
                            inflight.spawn(async move {
                                execute(&pool, &registry, &cfg, job).await;
                                drop(permit);
                                // a slot just opened up, go look for more work
                                wake.notify_one();
                            });
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "claim failed"),
                }
            }
            // got a full batch: there's probably more waiting, loop straight away
            if claimed > 0 && claimed == free {
                continue;
            }
            // otherwise sleep until notified, a slot frees up, or the poll
            // timer runs out (the timer covers missed notifications and
            // delayed jobs becoming due)
            tokio::select! {
                _ = wake.notified() => {}
                _ = tokio::time::sleep(self.cfg.poll_interval) => {}
                _ = shutdown.cancelled() => {}
            }
        }

        tracing::info!(worker = %self.cfg.id, running = inflight.len(), "draining");
        let drained = tokio::time::timeout(drain, async {
            while inflight.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            inflight.abort_all();
            match store::release_worker(&self.pool, &self.cfg.id).await {
                Ok(n) => tracing::warn!(jobs = n, "drain timed out, handed jobs back"),
                Err(e) => {
                    tracing::error!(error = %e, "could not hand jobs back, leases will expire")
                }
            }
        }
        tracing::info!(worker = %self.cfg.id, "stopped");
    }
}

/// LISTEN for ready jobs on our queue. reconnects if the connection drops;
/// polling keeps things moving in the meantime.
async fn listen(pool: PgPool, queue: String, wake: Arc<Notify>) {
    while !pool.is_closed() {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(error = %e, "listen connect failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if let Err(e) = listener.listen("conveyor_ready").await {
            tracing::warn!(error = %e, "listen failed");
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        loop {
            match listener.recv().await {
                Ok(n) if n.payload() == queue => wake.notify_one(),
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "listener dropped");
                    break;
                }
            }
        }
    }
}

/// every worker runs one of these. the update is a single statement, so it
/// doesn't matter that several processes reap at once.
async fn reaper(pool: PgPool, every: Duration) {
    // register at zero so the first reap shows up in increase()/rate().
    // a counter that appears already at 3 looks like no change to prometheus
    metrics::counter!("conveyor_jobs_reaped_total").increment(0);
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        match store::reap_expired(&pool).await {
            Ok(0) => {}
            Ok(n) => {
                metrics::counter!("conveyor_jobs_reaped_total").increment(n);
                tracing::warn!(jobs = n, "requeued jobs with expired leases")
            }
            Err(e) => tracing::warn!(error = %e, "reaper failed"),
        }
    }
}

/// keeps the lease alive while the handler runs. heartbeats at a third of the
/// lease so one slow round trip doesn't cost us the job.
async fn heartbeat(
    pool: PgPool,
    id: uuid::Uuid,
    lease: uuid::Uuid,
    ttl: Duration,
    lost: CancellationToken,
) {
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
    let span = tracing::info_span!(
        "job",
        otel.name = %format!("job {}", job.kind),
        otel.kind = "consumer",
        job.id = %job.id,
        job.kind = %job.kind,
        job.queue = %job.queue,
        job.attempt = job.attempts,
        job.outcome = tracing::field::Empty,
    );
    crate::telemetry::link_to_enqueuer(&span, job.trace_context.as_deref());
    run_one(pool, registry, cfg, job).instrument(span).await
}

async fn run_one(pool: &PgPool, registry: &Registry, cfg: &WorkerConfig, job: Job) {
    let id = job.id;
    let kind = job.kind.clone();
    let queue = job.queue.clone();
    let attempts = job.attempts;
    let Some(lease) = job.lease_id else {
        tracing::error!(%id, "claimed job has no lease id");
        return;
    };
    // how long it sat due but unclaimed. this is the number that tells you
    // you need more workers
    if let Some(started) = job.started_at {
        let waited = (started - job.run_at).num_milliseconds().max(0) as f64 / 1000.0;
        metrics::histogram!("conveyor_job_wait_seconds", "queue" => queue.clone()).record(waited);
    }

    let lost = CancellationToken::new();
    // both helper tasks die with us. if this future is dropped (drain timed
    // out, the worker got aborted) a detached heartbeat would keep the lease
    // alive forever and a detached handler would keep running unowned
    let _beat = AbortOnDrop(tokio::spawn(heartbeat(
        pool.clone(),
        id,
        lease,
        cfg.lease,
        lost.clone(),
    )));
    let started = std::time::Instant::now();

    let result = match registry.get(&kind) {
        // retrying won't make a handler appear
        None => Err(JobError::permanent(format!(
            "no handler registered for kind '{kind}'"
        ))),
        // run the handler in its own task so a panic shows up as a JoinError
        // instead of taking the worker down with it
        Some(h) => {
            let fut = h(JobCtx {
                job,
                lease_lost: lost.clone(),
            })
            .in_current_span();
            match tokio::spawn(fut).await {
                Ok(r) => r,
                Err(e) if e.is_panic() => Err("handler panicked".into()),
                Err(e) => Err(format!("handler task failed: {e}").into()),
            }
        }
    };
    drop(_beat);
    metrics::histogram!("conveyor_job_duration_seconds", "queue" => queue.clone(), "kind" => kind.clone())
        .record(started.elapsed().as_secs_f64());

    let recorded = match &result {
        Ok(()) => store::complete(pool, id, lease).await,
        Err(err) => {
            let delay = err.retry.then(|| cfg.backoff.delay(attempts));
            store::fail(pool, id, lease, &err.message, delay).await
        }
    };
    let outcome = match (&result, &recorded) {
        (_, Err(e)) => {
            tracing::error!(%id, error = %e, "could not record job outcome");
            "error"
        }
        (_, Ok(false)) => {
            tracing::warn!(%id, %kind, "finished after losing the lease, result dropped");
            "lost_lease"
        }
        (Ok(()), _) => "succeeded",
        (Err(err), _) => {
            tracing::info!(%id, %kind, attempts, error = %err.message, retry = err.retry, "job failed");
            "failed"
        }
    };
    tracing::Span::current().record("job.outcome", outcome);
    metrics::counter!("conveyor_jobs_finished_total", "queue" => queue, "kind" => kind, "outcome" => outcome)
        .increment(1);
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
