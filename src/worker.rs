use crate::backoff::Backoff;
use crate::completer::Completer;
use crate::job::Job;
use crate::limits::{self, LimitedKinds};
use crate::store;
use futures::future::BoxFuture;
use sqlx::postgres::PgListener;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use uuid::Uuid;

/// what a handler gets: the job row as it was claimed, and ways to cooperate
/// with the queue.
///
/// - `lease_lost` fires if another worker now owns the job. whatever the
///   handler does after that won't be recorded, so it should stop.
/// - `cancel_requested` fires when someone cancels the job while it runs.
/// - `set_result` stores a value on the job; workflow steps downstream can
///   read it with `parent_results`.
/// - `transaction` lets a handler write its own rows and mark the job done in
///   one commit, which makes the effect happen exactly once even if the job
///   runs twice (see the `transfer` demo handler).
#[derive(Clone)]
pub struct JobCtx {
    pub job: Job,
    pub lease_lost: CancellationToken,
    pub cancel_requested: CancellationToken,
    pool: PgPool,
    lease: Uuid,
    output: Arc<Mutex<Option<serde_json::Value>>>,
    committed: Arc<AtomicBool>,
}

impl JobCtx {
    pub fn should_stop(&self) -> bool {
        self.lease_lost.is_cancelled() || self.cancel_requested.is_cancelled()
    }

    /// resolves when the handler should give up: lease lost or cancelled
    pub async fn stopped(&self) {
        tokio::select! {
            _ = self.lease_lost.cancelled() => {}
            _ = self.cancel_requested.cancelled() => {}
        }
    }

    pub fn set_result(&self, value: serde_json::Value) {
        *self.output.lock().unwrap() = Some(value);
    }

    pub async fn parent_results(&self) -> Result<HashMap<String, serde_json::Value>, JobError> {
        store::parent_results(&self.pool, self.job.id)
            .await
            .map_err(|e| JobError::from(format!("reading parent results: {e}")))
    }

    /// a plain pooled connection, for handlers that talk to postgres
    pub async fn connection(&self) -> Result<sqlx::pool::PoolConnection<sqlx::Postgres>, JobError> {
        self.pool
            .acquire()
            .await
            .map_err(|e| JobError::from(format!("acquire: {e}")))
    }

    pub async fn transaction(&self) -> Result<JobTx, JobError> {
        let tx = self
            .pool
            .begin()
            .await
            .map_err(|e| JobError::from(format!("begin: {e}")))?;
        Ok(JobTx {
            tx,
            ctx: self.clone(),
        })
    }
}

/// a transaction that ends by marking the job succeeded. if we've lost the
/// lease by then, the completion matches no row and everything the handler
/// wrote in here is rolled back with it.
pub struct JobTx {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    ctx: JobCtx,
}

impl JobTx {
    pub fn conn(&mut self) -> &mut sqlx::PgConnection {
        &mut self.tx
    }

    pub async fn commit(mut self, result: Option<serde_json::Value>) -> HandlerResult {
        let ok = store::complete_on(
            &mut self.tx,
            self.ctx.job.id,
            self.ctx.lease,
            result.as_ref(),
        )
        .await
        .map_err(|e| JobError::from(format!("complete: {e}")))?;
        if !ok {
            // dropping the transaction rolls it back
            return Err(JobError::permanent(
                "lost the lease before commit, nothing was applied",
            ));
        }
        self.tx
            .commit()
            .await
            .map_err(|e| JobError::from(format!("commit: {e}")))?;
        self.ctx.committed.store(true, Ordering::SeqCst);
        Ok(())
    }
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
    /// after a cancel request, how long a handler gets to stop on its own
    /// before its task is aborted
    pub cancel_grace: Duration,
    /// share one update between jobs that finish at about the same time
    pub batch_completions: bool,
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
            cancel_grace: Duration::from_secs(5),
            batch_completions: true,
        }
    }
}

/// cancel tokens of the jobs this worker is running right now
type Running = Arc<Mutex<HashMap<Uuid, CancellationToken>>>;

pub struct Worker {
    pool: PgPool,
    registry: Arc<Registry>,
    cfg: Arc<WorkerConfig>,
    limited: LimitedKinds,
}

impl Worker {
    pub fn new(pool: PgPool, registry: Registry, cfg: WorkerConfig) -> Self {
        Self {
            pool,
            registry: Arc::new(registry),
            cfg: Arc::new(cfg),
            limited: LimitedKinds::default(),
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
        let running: Running = Default::default();
        let (completer, _completer_task) = if self.cfg.batch_completions {
            let (c, t) = Completer::spawn(self.pool.clone(), 256);
            (Some(c), Some(AbortOnDrop(t)))
        } else {
            (None, None)
        };
        tracing::info!(worker = %self.cfg.id, queue = %self.cfg.queue, "worker started");

        if let Err(e) = self.limited.refresh(&self.pool).await {
            tracing::warn!(error = %e, "could not load rate limits, will retry");
        }
        let _limits = AbortOnDrop(tokio::spawn(
            self.limited
                .clone()
                .keep_fresh(self.pool.clone(), Duration::from_secs(2)),
        ));
        // background helpers live exactly as long as this worker
        let _reaper = AbortOnDrop(tokio::spawn(reaper(
            self.pool.clone(),
            self.cfg.reap_interval,
        )));
        let _listen = AbortOnDrop(tokio::spawn(listen(
            self.pool.clone(),
            self.cfg.queue.clone(),
            wake.clone(),
            running.clone(),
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
                            let (pool, registry, cfg, wake, running, limited) = (
                                self.pool.clone(),
                                self.registry.clone(),
                                self.cfg.clone(),
                                wake.clone(),
                                running.clone(),
                                self.limited.clone(),
                            );
                            let completer = completer.clone();
                            inflight.spawn(async move {
                                let env = Env {
                                    pool: &pool,
                                    registry: &registry,
                                    cfg: &cfg,
                                    limited: &limited,
                                    completer: completer.as_ref(),
                                };
                                execute(env, &running, job).await;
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

/// LISTEN for two things: jobs becoming ready on our queue, and cancel
/// requests for jobs we're running. reconnects if the connection drops;
/// polling and heartbeats keep things working in the meantime.
async fn listen(pool: PgPool, queue: String, wake: Arc<Notify>, running: Running) {
    while !pool.is_closed() {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(error = %e, "listen connect failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if let Err(e) = listener
            .listen_all(["conveyor_ready", "conveyor_cancel"])
            .await
        {
            tracing::warn!(error = %e, "listen failed");
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        loop {
            match listener.recv().await {
                Ok(n) if n.channel() == "conveyor_ready" => {
                    if n.payload() == queue {
                        wake.notify_one()
                    }
                }
                Ok(n) => {
                    let token = n
                        .payload()
                        .parse::<Uuid>()
                        .ok()
                        .and_then(|id| running.lock().unwrap().get(&id).cloned());
                    if let Some(t) = token {
                        t.cancel();
                    }
                }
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
/// lease so one slow round trip doesn't cost us the job. also the fallback
/// for cancel requests whose notification we missed.
async fn heartbeat(
    pool: PgPool,
    id: Uuid,
    lease: Uuid,
    ttl: Duration,
    lost: CancellationToken,
    cancel: CancellationToken,
) {
    let mut tick = tokio::time::interval(ttl / 3);
    tick.tick().await;
    loop {
        tick.tick().await;
        match store::heartbeat_status(&pool, id, lease, ttl).await {
            Ok(store::Beat::Held) => {}
            Ok(store::Beat::CancelRequested) => cancel.cancel(),
            Ok(store::Beat::Lost) => {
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

/// what a job run needs from its worker
#[derive(Clone, Copy)]
struct Env<'a> {
    pool: &'a PgPool,
    registry: &'a Registry,
    cfg: &'a WorkerConfig,
    limited: &'a LimitedKinds,
    completer: Option<&'a Completer>,
}

async fn execute(env: Env<'_>, running: &Running, job: Job) {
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
    let id = job.id;
    let cancel = CancellationToken::new();
    // a cancel can land before we even start, the notification would be gone by then
    if job.cancel_requested_at.is_some() {
        cancel.cancel();
    }
    running.lock().unwrap().insert(id, cancel.clone());
    run_one(env, job, cancel).instrument(span).await;
    running.lock().unwrap().remove(&id);
}

async fn run_one(env: Env<'_>, job: Job, cancel: CancellationToken) {
    let Env {
        pool,
        registry,
        cfg,
        limited,
        completer,
    } = env;
    let id = job.id;
    let in_workflow = job.workflow_id.is_some();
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

    if limited.contains(&kind) {
        match limits::take(pool, &kind).await {
            Ok(None) => {}
            Ok(Some(wait)) => {
                // spread the deferred jobs out a little so they don't all
                // come back for the same token at the same instant
                let wait = wait + wait.mul_f64(fastrand::f64() * 0.5) + Duration::from_millis(5);
                if let Err(e) = limits::defer(pool, id, lease, wait).await {
                    tracing::warn!(%id, error = %e, "could not defer throttled job, its lease will expire");
                }
                tracing::Span::current().record("job.outcome", "throttled");
                metrics::counter!("conveyor_jobs_throttled_total", "queue" => queue, "kind" => kind).increment(1);
                return;
            }
            // if the limit table is unreachable, so is the job table; let
            // the usual paths deal with it rather than guessing
            Err(e) => tracing::warn!(%id, error = %e, "rate limit check failed, running anyway"),
        }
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
        cancel.clone(),
    )));
    let started = std::time::Instant::now();
    let output = Arc::new(Mutex::new(None));
    let committed = Arc::new(AtomicBool::new(false));

    let result = match registry.get(&kind) {
        // retrying won't make a handler appear
        None => Err(JobError::permanent(format!(
            "no handler registered for kind '{kind}'"
        ))),
        // run the handler in its own task so a panic shows up as a JoinError
        // instead of taking the worker down with it
        Some(h) => {
            let ctx = JobCtx {
                job,
                lease_lost: lost.clone(),
                cancel_requested: cancel.clone(),
                pool: pool.clone(),
                lease,
                output: output.clone(),
                committed: committed.clone(),
            };
            let mut handler = AbortOnDrop(tokio::spawn(h(ctx).in_current_span()));
            // a handler that ignores a cancel gets `cancel_grace` and then
            // its task is aborted
            let forced = async {
                cancel.cancelled().await;
                tokio::time::sleep(cfg.cancel_grace).await;
            };
            tokio::select! {
                r = &mut handler.0 => match r {
                    Ok(r) => r,
                    Err(e) if e.is_panic() => Err("handler panicked".into()),
                    Err(e) => Err(format!("handler task failed: {e}").into()),
                },
                _ = forced => Err(JobError::permanent("cancelled, handler didn't stop in time")),
            }
        }
    };
    drop(_beat);
    metrics::histogram!("conveyor_job_duration_seconds", "queue" => queue.clone(), "kind" => kind.clone())
        .record(started.elapsed().as_secs_f64());

    let result_value = output.lock().unwrap().take();
    let cancelled = cancel.is_cancelled();
    let recorded = if committed.load(Ordering::SeqCst) {
        // the handler already marked it done inside its own transaction
        Ok(true)
    } else {
        match &result {
            // a handler that finished its work despite a cancel still finished
            Ok(()) if completer.is_some() && !in_workflow => completer
                .unwrap()
                .complete(id, lease, result_value)
                .await
                .map_err(store::StoreError::Invalid),
            Ok(()) => {
                let mut conn = match pool.acquire().await {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::error!(%id, error = %e, "no connection to record success");
                        return;
                    }
                };
                store::complete_on(&mut conn, id, lease, result_value.as_ref()).await
            }
            Err(_) if cancelled => store::finish_cancelled(pool, id, lease).await,
            Err(err) => {
                let delay = err.retry.then(|| cfg.backoff.delay(attempts));
                store::fail(pool, id, lease, &err.message, delay).await
            }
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
        (Err(_), _) if cancelled => "cancelled",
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
