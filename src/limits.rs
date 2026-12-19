//! rate limits per job kind, enforced across every worker at once.
//!
//! each limited kind is a token bucket stored as one row. taking a token is a
//! single update that refills the bucket for the time since it was last
//! touched and takes one if there is one. the row lock makes it exact no
//! matter how many workers ask at the same moment. a job that doesn't get a
//! token goes back in line for when the next one will be there, without
//! using up an attempt.
use crate::store::StoreError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct Limit {
    pub kind: String,
    pub per_second: f64,
    pub burst: f64,
    pub tokens: f64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct LimitSpec {
    pub per_second: f64,
    /// how many can go at once after a quiet spell. defaults to per_second
    pub burst: Option<f64>,
}

pub async fn set(pool: &PgPool, kind: &str, spec: &LimitSpec) -> Result<Limit, StoreError> {
    let burst = spec.burst.unwrap_or(spec.per_second).max(1.0);
    if !(spec.per_second > 0.0 && spec.per_second.is_finite()) {
        return Err(StoreError::Invalid("per_second must be above zero".into()));
    }
    Ok(sqlx::query_as::<_, Limit>(
        "insert into rate_limits (kind, per_second, burst, tokens) values ($1, $2, $3, $3)
         on conflict (kind) do update set per_second = excluded.per_second, burst = excluded.burst,
             tokens = least(rate_limits.tokens, excluded.burst)
         returning *",
    )
    .bind(kind)
    .bind(spec.per_second)
    .bind(burst)
    .fetch_one(pool)
    .await?)
}

pub async fn list(pool: &PgPool) -> Result<Vec<Limit>, StoreError> {
    Ok(
        sqlx::query_as::<_, Limit>("select * from rate_limits order by kind")
            .fetch_all(pool)
            .await?,
    )
}

pub async fn delete(pool: &PgPool, kind: &str) -> Result<(), StoreError> {
    let r = sqlx::query("delete from rate_limits where kind = $1")
        .bind(kind)
        .execute(pool)
        .await?;
    if r.rows_affected() == 0 {
        return Err(StoreError::NotFound);
    }
    Ok(())
}

/// None: go ahead. Some(wait): no token, the next one is about `wait` away.
pub async fn take(pool: &PgPool, kind: &str) -> Result<Option<Duration>, StoreError> {
    let row: Option<(bool, f64)> = sqlx::query_as(
        "with b as (
             select kind, per_second,
                    least(burst, tokens + extract(epoch from clock_timestamp() - updated_at) * per_second) as avail
             from rate_limits where kind = $1
             for update
         )
         update rate_limits r
            set tokens = case when b.avail >= 1 then b.avail - 1 else b.avail end,
                updated_at = clock_timestamp()
           from b where r.kind = b.kind
         returning b.avail >= 1, greatest(0, 1 - b.avail) / b.per_second",
    )
    .bind(kind)
    .fetch_optional(pool)
    .await?;
    Ok(match row {
        None | Some((true, _)) => None,
        Some((false, secs)) => Some(Duration::from_secs_f64(secs)),
    })
}

/// put a claimed job back without counting the attempt
pub async fn defer(
    pool: &PgPool,
    id: Uuid,
    lease: Uuid,
    wait: Duration,
) -> Result<bool, StoreError> {
    let r = sqlx::query(
        "update jobs set state = 'queued', attempts = attempts - 1,
                run_at = now() + $3 * interval '1 millisecond',
                locked_by = null, lease_id = null, lease_expires_at = null, updated_at = now()
         where id = $1 and lease_id = $2 and state = 'running'",
    )
    .bind(id)
    .bind(lease)
    .bind(wait.as_millis() as i64)
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// which kinds have a limit, refreshed in the background so unlimited kinds
/// (most of them) never pay for a bucket lookup
#[derive(Clone, Default)]
pub struct LimitedKinds(Arc<RwLock<HashSet<String>>>);

impl LimitedKinds {
    pub fn contains(&self, kind: &str) -> bool {
        self.0.read().unwrap().contains(kind)
    }

    pub async fn refresh(&self, pool: &PgPool) -> Result<(), StoreError> {
        let kinds: Vec<String> = sqlx::query_scalar("select kind from rate_limits")
            .fetch_all(pool)
            .await?;
        *self.0.write().unwrap() = kinds.into_iter().collect();
        Ok(())
    }

    pub async fn keep_fresh(self, pool: PgPool, every: Duration) {
        let mut t = tokio::time::interval(every);
        loop {
            t.tick().await;
            if let Err(e) = self.refresh(&pool).await {
                tracing::warn!(error = %e, "refreshing rate limits failed");
            }
        }
    }
}
