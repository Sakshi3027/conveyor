use crate::job::{Job, JobState, NewJob};
use sqlx::PgPool;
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

pub async fn enqueue(pool: &PgPool, new: &NewJob) -> Result<Job, StoreError> {
    if new.kind.trim().is_empty() {
        return Err(StoreError::Invalid("kind is required".into()));
    }
    if new.max_attempts < 1 {
        return Err(StoreError::Invalid("max_attempts must be at least 1".into()));
    }
    let job = sqlx::query_as::<_, Job>(
        "insert into jobs (id, queue, kind, payload, max_attempts, run_at)
         values ($1, $2, $3, $4, $5, coalesce($6, now()))
         returning *",
    )
    .bind(Uuid::new_v4())
    .bind(&new.queue)
    .bind(&new.kind)
    .bind(&new.payload)
    .bind(new.max_attempts)
    .bind(new.run_at)
    .fetch_one(pool)
    .await?;
    Ok(job)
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
pub async fn claim(
    pool: &PgPool,
    queues: &[String],
    worker: &str,
    limit: i64,
) -> Result<Vec<Job>, StoreError> {
    let jobs = sqlx::query_as::<_, Job>(
        "update jobs set state = 'running', attempts = attempts + 1,
                locked_by = $2, started_at = now(), updated_at = now()
         where id in (
             select id from jobs
             where state = 'queued' and queue = any($1) and run_at <= now()
             order by run_at
             limit $3
             for update skip locked
         )
         returning *",
    )
    .bind(queues)
    .bind(worker)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(jobs)
}

pub async fn complete(pool: &PgPool, id: Uuid) -> Result<(), StoreError> {
    sqlx::query(
        "update jobs set state = 'succeeded', finished_at = now(), updated_at = now(),
                locked_by = null, last_error = null
         where id = $1 and state = 'running'",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail(pool: &PgPool, id: Uuid, error: &str) -> Result<(), StoreError> {
    sqlx::query(
        "update jobs set
            state = case when attempts >= max_attempts then 'dead'::job_state else 'queued' end,
            finished_at = case when attempts >= max_attempts then now() end,
            last_error = $2, locked_by = null, updated_at = now()
         where id = $1 and state = 'running'",
    )
    .bind(id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
