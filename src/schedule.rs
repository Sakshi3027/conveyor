//! cron schedules. each tick enqueues one job per due schedule and moves its
//! next_run_at forward. any number of workers can tick at once: skip locked
//! hands each due row to exactly one of them, and the job's unique key is the
//! schedule name plus the slot time, so even a retried tick can't double fire.
use crate::job::NewJob;
use crate::store::{self, StoreError};
use chrono::{DateTime, Utc};
use croner::Cron;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct Schedule {
    pub name: String,
    pub cron: String,
    pub kind: String,
    pub queue: String,
    pub payload: serde_json::Value,
    pub next_run_at: DateTime<Utc>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct ScheduleSpec {
    pub cron: String,
    pub kind: String,
    #[serde(default = "default_queue")]
    pub queue: String,
    #[serde(default)]
    pub payload: Option<serde_json::Value>,
}

fn default_queue() -> String {
    "default".into()
}

pub fn next_after(expr: &str, after: DateTime<Utc>) -> Result<DateTime<Utc>, StoreError> {
    // five fields like normal cron, or six with seconds in front
    let cron = Cron::new(expr)
        .with_seconds_optional()
        .parse()
        .map_err(|e| StoreError::Invalid(format!("bad cron '{expr}': {e}")))?;
    cron.find_next_occurrence(&after, false)
        .map_err(|e| StoreError::Invalid(format!("cron '{expr}' never fires: {e}")))
}

pub async fn upsert(
    pool: &PgPool,
    name: &str,
    spec: &ScheduleSpec,
) -> Result<Schedule, StoreError> {
    let next = next_after(&spec.cron, Utc::now())?;
    let s = sqlx::query_as::<_, Schedule>(
        "insert into schedules (name, cron, kind, queue, payload, next_run_at)
         values ($1, $2, $3, $4, coalesce($5, '{}'), $6)
         on conflict (name) do update set
            cron = excluded.cron, kind = excluded.kind, queue = excluded.queue,
            payload = excluded.payload, next_run_at = excluded.next_run_at
         returning *",
    )
    .bind(name)
    .bind(&spec.cron)
    .bind(&spec.kind)
    .bind(&spec.queue)
    .bind(&spec.payload)
    .bind(next)
    .fetch_one(pool)
    .await?;
    Ok(s)
}

pub async fn list(pool: &PgPool) -> Result<Vec<Schedule>, StoreError> {
    Ok(
        sqlx::query_as::<_, Schedule>("select * from schedules order by name")
            .fetch_all(pool)
            .await?,
    )
}

pub async fn delete(pool: &PgPool, name: &str) -> Result<(), StoreError> {
    let r = sqlx::query("delete from schedules where name = $1")
        .bind(name)
        .execute(pool)
        .await?;
    if r.rows_affected() == 0 {
        return Err(StoreError::NotFound);
    }
    Ok(())
}

/// fire whatever is due. returns how many jobs were enqueued.
pub async fn tick(pool: &PgPool) -> Result<usize, StoreError> {
    let mut tx = pool.begin().await?;
    let due = sqlx::query_as::<_, Schedule>(
        "select * from schedules where next_run_at <= now()
         order by next_run_at limit 100
         for update skip locked",
    )
    .fetch_all(&mut *tx)
    .await?;

    let now = Utc::now();
    for s in &due {
        let mut job = NewJob::new(&s.kind, s.payload.clone());
        job.queue = s.queue.clone();
        job.unique_key = Some(format!("cron:{}:{}", s.name, s.next_run_at.timestamp()));
        store::enqueue_on(&mut tx, &job).await?;

        // if we were down for a while we fire once, not once per missed slot
        let next = next_after(&s.cron, now)?;
        sqlx::query("update schedules set next_run_at = $2, last_run_at = now() where name = $1")
            .bind(&s.name)
            .bind(next)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(due.len())
}

pub async fn run(pool: PgPool, every: Duration) {
    let mut t = tokio::time::interval(every);
    loop {
        t.tick().await;
        if pool.is_closed() {
            return;
        }
        match tick(&pool).await {
            Ok(0) => {}
            Ok(n) => tracing::info!(fired = n, "schedules fired"),
            Err(e) => tracing::warn!(error = %e, "schedule tick failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn next_slot() {
        let t = Utc.with_ymd_and_hms(2026, 1, 1, 10, 7, 30).unwrap();
        let n = next_after("*/15 * * * *", t).unwrap();
        assert_eq!(n, Utc.with_ymd_and_hms(2026, 1, 1, 10, 15, 0).unwrap());
    }

    #[test]
    fn rejects_garbage() {
        assert!(next_after("every tuesday", Utc::now()).is_err());
    }
}
