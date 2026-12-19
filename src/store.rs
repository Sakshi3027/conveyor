use crate::job::{Job, JobState, NewJob};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("job not found")]
    NotFound,
    #[error("{0}")]
    Invalid(String),
    #[error("job is {}, can't do that", .0.as_str())]
    WrongState(JobState),
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

/// what enqueue did: made a new job, or found a live one with the same unique key
pub enum Enqueued {
    Created(Job),
    Existing(Job),
}

impl Enqueued {
    pub fn job(&self) -> &Job {
        match self {
            Enqueued::Created(j) | Enqueued::Existing(j) => j,
        }
    }
}

pub async fn enqueue(pool: &PgPool, new: &NewJob) -> Result<Enqueued, StoreError> {
    let mut conn = pool.acquire().await?;
    enqueue_on(&mut conn, new).await
}

/// same as enqueue but on a connection you already hold, so callers can
/// enqueue inside their own transaction (job exists iff their write commits)
pub async fn enqueue_on(conn: &mut PgConnection, new: &NewJob) -> Result<Enqueued, StoreError> {
    if new.kind.trim().is_empty() {
        return Err(StoreError::Invalid("kind is required".into()));
    }
    if new.max_attempts < 1 {
        return Err(StoreError::Invalid(
            "max_attempts must be at least 1".into(),
        ));
    }
    // two tries: the live job we collided with can finish between our insert
    // and our select, and then there's nothing to return but room to insert
    for _ in 0..2 {
        let inserted = sqlx::query_as::<_, Job>(
            "insert into jobs (id, queue, kind, payload, max_attempts, run_at, priority, unique_key, trace_context)
             values ($1, $2, $3, $4, $5, coalesce($6, now()), $7, $8, $9)
             on conflict (queue, unique_key)
                 where unique_key is not null and state in ('queued', 'running')
                 do nothing
             returning *",
        )
        .bind(Uuid::new_v4())
        .bind(&new.queue)
        .bind(&new.kind)
        .bind(&new.payload)
        .bind(new.max_attempts)
        .bind(new.run_at)
        .bind(new.priority)
        .bind(&new.unique_key)
        .bind(crate::telemetry::current_traceparent())
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(job) = inserted {
            metrics::counter!("conveyor_jobs_enqueued_total", "queue" => job.queue.clone(), "kind" => job.kind.clone())
                .increment(1);
            return Ok(Enqueued::Created(job));
        }
        let existing = sqlx::query_as::<_, Job>(
            "select * from jobs
             where queue = $1 and unique_key = $2 and state in ('queued', 'running')",
        )
        .bind(&new.queue)
        .bind(&new.unique_key)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(job) = existing {
            return Ok(Enqueued::Existing(job));
        }
    }
    Err(StoreError::Invalid(
        "unique key kept flipping, try again".into(),
    ))
}

/// many jobs in one round trip. no unique keys here: batch is for bulk loads,
/// where dedupe would turn into a row-by-row loop anyway.
pub async fn enqueue_batch(pool: &PgPool, jobs: &[NewJob]) -> Result<u64, StoreError> {
    if jobs.is_empty() || jobs.len() > 10_000 {
        return Err(StoreError::Invalid(
            "batch must hold 1 to 10000 jobs".into(),
        ));
    }
    if let Some(j) = jobs
        .iter()
        .find(|j| j.kind.trim().is_empty() || j.max_attempts < 1 || j.unique_key.is_some())
    {
        return Err(StoreError::Invalid(format!(
            "every job needs a kind and max_attempts >= 1, and no unique_key (offender: '{}')",
            j.kind
        )));
    }
    let ids: Vec<Uuid> = jobs.iter().map(|_| Uuid::new_v4()).collect();
    let queues: Vec<&str> = jobs.iter().map(|j| j.queue.as_str()).collect();
    let kinds: Vec<&str> = jobs.iter().map(|j| j.kind.as_str()).collect();
    let payloads: Vec<&serde_json::Value> = jobs.iter().map(|j| &j.payload).collect();
    let attempts: Vec<i32> = jobs.iter().map(|j| j.max_attempts).collect();
    let priorities: Vec<i16> = jobs.iter().map(|j| j.priority).collect();
    let r = sqlx::query(
        "insert into jobs (id, queue, kind, payload, max_attempts, priority, trace_context)
         select *, $7 from unnest($1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::int[], $6::smallint[])",
    )
    .bind(&ids)
    .bind(&queues)
    .bind(&kinds)
    .bind(&payloads)
    .bind(&attempts)
    .bind(&priorities)
    .bind(crate::telemetry::current_traceparent())
    .execute(pool)
    .await?;
    let mut per: std::collections::HashMap<(&str, &str), u64> = Default::default();
    for j in jobs {
        *per.entry((j.queue.as_str(), j.kind.as_str())).or_default() += 1;
    }
    for ((queue, kind), n) in per {
        metrics::counter!("conveyor_jobs_enqueued_total", "queue" => queue.to_string(), "kind" => kind.to_string())
            .increment(n);
    }
    Ok(r.rows_affected())
}

pub async fn get(pool: &PgPool, id: Uuid) -> Result<Job, StoreError> {
    sqlx::query_as::<_, Job>("select * from jobs where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or(StoreError::NotFound)
}

pub async fn list(
    pool: &PgPool,
    state: Option<JobState>,
    queue: Option<&str>,
    limit: i64,
) -> Result<Vec<Job>, StoreError> {
    let jobs = sqlx::query_as::<_, Job>(
        "select * from jobs
         where ($1::job_state is null or state = $1)
           and ($2::text is null or queue = $2)
         order by created_at desc
         limit $3",
    )
    .bind(state)
    .bind(queue)
    .bind(limit.clamp(1, 500))
    .fetch_all(pool)
    .await?;
    Ok(jobs)
}

/// only a job nobody has picked up yet can be cancelled. a running job
/// would need to cooperate, and we don't pretend otherwise.
pub async fn cancel(pool: &PgPool, id: Uuid) -> Result<Job, StoreError> {
    let job = sqlx::query_as::<_, Job>(
        "update jobs set state = 'cancelled', finished_at = now(), updated_at = now()
         where id = $1 and state = 'queued'
         returning *",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    match job {
        Some(j) => Ok(j),
        None => Err(StoreError::WrongState(get(pool, id).await?.state)),
    }
}

/// grab up to `limit` due jobs. skip locked means two workers polling at the
/// same moment never block on each other or get the same row, they just
/// walk past whatever the other one already holds.
///
/// one queue per call on purpose: with `queue = any(...)` postgres can't read
/// the index in priority order, so it fetches every queued row and sorts them
/// just to return a handful. that made each claim cost as much as the whole
/// backlog. with a plain `queue = $1` the index hands rows over already sorted
/// and the scan stops after `limit`.
pub async fn claim(
    pool: &PgPool,
    queue: &str,
    worker: &str,
    limit: i64,
    lease: Duration,
) -> Result<Vec<Job>, StoreError> {
    let jobs = sqlx::query_as::<_, Job>(
        "update jobs set state = 'running', attempts = attempts + 1,
                locked_by = $2, started_at = now(), updated_at = now(),
                lease_id = gen_random_uuid(),
                lease_expires_at = now() + $4 * interval '1 millisecond'
         where id in (
             select id from jobs
             where state = 'queued' and queue = $1 and run_at <= now()
             order by priority desc, run_at
             limit $3
             for update skip locked
         )
         returning *",
    )
    .bind(queue)
    .bind(worker)
    .bind(limit)
    .bind(lease.as_millis() as i64)
    .fetch_all(pool)
    .await?;
    Ok(jobs)
}

/// false means we no longer held the lease: someone else owns the job now,
/// so whatever we did doesn't get recorded
pub async fn complete(pool: &PgPool, id: Uuid, lease: Uuid) -> Result<bool, StoreError> {
    let r = sqlx::query(
        "update jobs set state = 'succeeded', finished_at = now(), updated_at = now(),
                locked_by = null, lease_id = null, lease_expires_at = null, last_error = null
         where id = $1 and lease_id = $2 and state = 'running'",
    )
    .bind(id)
    .bind(lease)
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// `retry_in: None` means don't bother retrying, straight to dead.
/// a job that has used up its attempts goes dead either way.
pub async fn fail(
    pool: &PgPool,
    id: Uuid,
    lease: Uuid,
    error: &str,
    retry_in: Option<Duration>,
) -> Result<bool, StoreError> {
    let retry_ms = retry_in.map(|d| d.as_millis() as i64);
    let r = sqlx::query(
        "update jobs set
            state = case when $3::bigint is null or attempts >= max_attempts
                         then 'dead'::job_state else 'queued' end,
            run_at = case when $3::bigint is null or attempts >= max_attempts
                          then run_at else now() + $3 * interval '1 millisecond' end,
            finished_at = case when $3::bigint is null or attempts >= max_attempts then now() end,
            last_error = $2, locked_by = null, lease_id = null, lease_expires_at = null,
            updated_at = now()
         where id = $1 and lease_id = $4 and state = 'running'",
    )
    .bind(id)
    .bind(error)
    .bind(retry_ms)
    .bind(lease)
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// push the lease out while the handler is still working. false = lease is gone.
pub async fn heartbeat(
    pool: &PgPool,
    id: Uuid,
    lease: Uuid,
    extend: Duration,
) -> Result<bool, StoreError> {
    let r = sqlx::query(
        "update jobs set lease_expires_at = now() + $3 * interval '1 millisecond'
         where id = $1 and lease_id = $2 and state = 'running'",
    )
    .bind(id)
    .bind(lease)
    .bind(extend.as_millis() as i64)
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// jobs whose worker stopped heartbeating (crashed, got partitioned, froze).
/// they go back in line, or to dead if that was their last attempt.
pub async fn reap_expired(pool: &PgPool) -> Result<u64, StoreError> {
    let r = sqlx::query(
        "update jobs set
            state = case when attempts >= max_attempts then 'dead'::job_state else 'queued' end,
            finished_at = case when attempts >= max_attempts then now() end,
            run_at = now(),
            last_error = 'lease expired, ' || coalesce(locked_by, 'worker') || ' went away',
            locked_by = null, lease_id = null, lease_expires_at = null, updated_at = now()
         where state = 'running' and lease_expires_at < now()",
    )
    .execute(pool)
    .await?;
    Ok(r.rows_affected())
}

/// put a dead job back in line with a fresh set of attempts
pub async fn retry(pool: &PgPool, id: Uuid) -> Result<Job, StoreError> {
    let job = sqlx::query_as::<_, Job>(
        "update jobs set state = 'queued', attempts = 0, run_at = now(),
                finished_at = null, updated_at = now()
         where id = $1 and state = 'dead'
         returning *",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    match job {
        Some(j) => Ok(j),
        None => Err(StoreError::WrongState(get(pool, id).await?.state)),
    }
}

#[derive(Debug, serde::Serialize, sqlx::FromRow)]
pub struct QueueStats {
    pub queue: String,
    pub queued: i64,
    pub running: i64,
    pub succeeded: i64,
    pub dead: i64,
    pub cancelled: i64,
    pub blocked: i64,
}

pub async fn stats(pool: &PgPool) -> Result<Vec<QueueStats>, StoreError> {
    let rows = sqlx::query_as::<_, QueueStats>(
        "select queue,
                count(*) filter (where state = 'queued')    as queued,
                count(*) filter (where state = 'running')   as running,
                count(*) filter (where state = 'succeeded') as succeeded,
                count(*) filter (where state = 'dead')      as dead,
                count(*) filter (where state = 'cancelled') as cancelled,
                count(*) filter (where state = 'blocked')   as blocked
         from jobs group by queue order by queue",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// give back every job a worker still holds, e.g. when it's shutting down.
/// the attempt still counts: the handler did start, and might have done half
/// of whatever it does.
pub async fn release_worker(pool: &PgPool, worker: &str) -> Result<u64, StoreError> {
    let r = sqlx::query(
        "update jobs set
            state = case when attempts >= max_attempts then 'dead'::job_state else 'queued' end,
            finished_at = case when attempts >= max_attempts then now() end,
            run_at = now(), last_error = 'worker shut down mid job',
            locked_by = null, lease_id = null, lease_expires_at = null, updated_at = now()
         where state = 'running' and locked_by = $1",
    )
    .bind(worker)
    .execute(pool)
    .await?;
    Ok(r.rows_affected())
}

/// publish queue depth as gauges. counters only tell you about traffic, this
/// tells you about backlog, which is what you actually alert on.
pub async fn sample_depth(pool: PgPool, every: Duration) {
    let mut t = tokio::time::interval(every);
    loop {
        t.tick().await;
        let Ok(rows) = stats(&pool).await else {
            continue;
        };
        let names: Vec<String> = rows.iter().map(|q| q.queue.clone()).collect();
        for q in rows {
            for (state, n) in [
                ("queued", q.queued),
                ("running", q.running),
                ("blocked", q.blocked),
                ("dead", q.dead),
            ] {
                metrics::gauge!("conveyor_queue_depth", "queue" => q.queue.clone(), "state" => state).set(n as f64);
            }
        }
        // oldest due job per queue: "how far behind are we", in seconds
        let lag: Result<Vec<(String, f64)>, _> = sqlx::query_as(
            "select queue, extract(epoch from now() - min(run_at))::float8
             from jobs where state = 'queued' and run_at <= now() group by queue",
        )
        .fetch_all(&pool)
        .await;
        if let Ok(lag) = lag {
            // queues that caught up don't show in the query, so zero everything first
            for q in &names {
                metrics::gauge!("conveyor_queue_lag_seconds", "queue" => q.clone()).set(0.0);
            }
            for (queue, secs) in lag {
                metrics::gauge!("conveyor_queue_lag_seconds", "queue" => queue).set(secs);
            }
        }
    }
}
