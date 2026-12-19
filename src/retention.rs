//! moves finished jobs into the monthly partitioned jobs_history table and
//! drops history partitions past the retention window.
//!
//! every process runs the loop, but an advisory lock means only one of them
//! does the work on any given tick.
use crate::store::StoreError;
use chrono::{DateTime, Datelike, Months, NaiveDate, TimeZone, Utc};
use sqlx::PgPool;
use std::time::Duration;

const LOCK_KEY: i64 = 0x636f_6e76_6579; // "convey"

#[derive(Clone, Copy, Debug)]
pub struct Retention {
    /// finished jobs stay in the live table this long
    pub archive_after: Duration,
    /// and in history this long after that
    pub keep_history: Duration,
    pub batch: i64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            archive_after: Duration::from_secs(24 * 3600),
            keep_history: Duration::from_secs(30 * 24 * 3600),
            batch: 5_000,
        }
    }
}

fn month_start(t: DateTime<Utc>) -> NaiveDate {
    NaiveDate::from_ymd_opt(t.year(), t.month(), 1).unwrap()
}

fn partition_name(start: NaiveDate) -> String {
    format!("jobs_history_y{}m{:02}", start.year(), start.month())
}

/// make sure last month, this month and the next two have partitions, so
/// archiving never falls into the default partition in normal operation
pub async fn ensure_partitions(pool: &PgPool, now: DateTime<Utc>) -> Result<(), StoreError> {
    let first = month_start(now) - Months::new(1);
    for i in 0..4 {
        let start = first + Months::new(i);
        let end = start + Months::new(1);
        let sql = format!(
            "create table if not exists {} partition of jobs_history for values from ('{start}') to ('{end}')",
            partition_name(start)
        );
        sqlx::query(&sql).execute(pool).await?;
    }
    Ok(())
}

/// moves one batch, returns how many rows moved. workflow steps only go once
/// their whole workflow is finished, so the trigger never looks for a parent
/// that has already left.
pub async fn archive_batch(pool: &PgPool, r: &Retention) -> Result<u64, StoreError> {
    let res = sqlx::query(
        "with moved as (
             delete from jobs where id in (
                 select id from jobs j
                 where state in ('succeeded', 'dead', 'cancelled')
                   and finished_at < now() - $1 * interval '1 millisecond'
                   and (workflow_id is null or exists (
                        select 1 from workflows w where w.id = j.workflow_id and w.state <> 'running'))
                 order by finished_at
                 limit $2
                 for update skip locked
             )
             returning *
         )
         insert into jobs_history select * from moved",
    )
    .bind(r.archive_after.as_millis() as i64)
    .bind(r.batch)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// drops monthly partitions that ended before the retention window
pub async fn drop_expired(
    pool: &PgPool,
    r: &Retention,
    now: DateTime<Utc>,
) -> Result<Vec<String>, StoreError> {
    let cutoff =
        now - chrono::Duration::from_std(r.archive_after + r.keep_history).unwrap_or_default();
    let names: Vec<String> = sqlx::query_scalar(
        "select c.relname from pg_inherits i
         join pg_class c on c.oid = i.inhrelid
         join pg_class p on p.oid = i.inhparent
         where p.relname = 'jobs_history' and c.relname ~ '^jobs_history_y[0-9]{4}m[0-9]{2}$'",
    )
    .fetch_all(pool)
    .await?;
    let mut dropped = Vec::new();
    for name in names {
        let (y, m) = (&name[14..18], &name[19..21]);
        let (Ok(y), Ok(m)) = (y.parse::<i32>(), m.parse::<u32>()) else {
            continue;
        };
        let Some(start) = NaiveDate::from_ymd_opt(y, m, 1) else {
            continue;
        };
        let end = Utc.from_utc_datetime(&(start + Months::new(1)).and_hms_opt(0, 0, 0).unwrap());
        if end <= cutoff {
            sqlx::query(&format!("drop table {name}"))
                .execute(pool)
                .await?;
            dropped.push(name);
        }
    }
    Ok(dropped)
}

/// one maintenance pass, if we win the lock. returns rows archived.
pub async fn tick(pool: &PgPool, r: &Retention) -> Result<u64, StoreError> {
    let mut conn = pool.acquire().await?;
    let got: bool = sqlx::query_scalar("select pg_try_advisory_lock($1)")
        .bind(LOCK_KEY)
        .fetch_one(&mut *conn)
        .await?;
    if !got {
        return Ok(0);
    }
    let result = async {
        let now = Utc::now();
        ensure_partitions(pool, now).await?;
        let mut moved = 0;
        loop {
            let n = archive_batch(pool, r).await?;
            moved += n;
            if n < r.batch as u64 {
                break;
            }
        }
        for name in drop_expired(pool, r, now).await? {
            tracing::info!(partition = %name, "dropped expired job history");
        }
        Ok::<_, StoreError>(moved)
    }
    .await;
    let _ = sqlx::query("select pg_advisory_unlock($1)")
        .bind(LOCK_KEY)
        .execute(&mut *conn)
        .await;
    result
}

pub async fn run(pool: PgPool, r: Retention, every: Duration) {
    let mut t = tokio::time::interval(every);
    loop {
        t.tick().await;
        if pool.is_closed() {
            return;
        }
        match tick(&pool, &r).await {
            Ok(0) => {}
            Ok(n) => {
                metrics::counter!("conveyor_jobs_archived_total").increment(n);
                tracing::info!(jobs = n, "archived finished jobs")
            }
            Err(e) => tracing::warn!(error = %e, "retention pass failed"),
        }
    }
}
