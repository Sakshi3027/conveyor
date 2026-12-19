//! the full loop: real Worker, real handlers, real postgres.
use conveyor::job::{JobState, NewJob};
use conveyor::schedule::{self, ScheduleSpec};
use conveyor::store;
use conveyor::worker::{JobError, Registry, Worker, WorkerConfig};
use serde_json::json;
use sqlx::PgPool;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn fast_cfg() -> WorkerConfig {
    WorkerConfig {
        concurrency: 4,
        poll_interval: Duration::from_millis(50),
        lease: Duration::from_millis(600),
        reap_interval: Duration::from_millis(100),
        backoff: conveyor::backoff::Backoff {
            base: Duration::from_millis(10),
            max: Duration::from_millis(50),
        },
        ..Default::default()
    }
}

async fn wait_until(pool: &PgPool, sql: &str, want: i64) {
    for _ in 0..200 {
        let n: i64 = sqlx::query_scalar(sql).fetch_one(pool).await.unwrap();
        if n == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for `{sql}` to be {want}");
}

#[sqlx::test]
async fn runs_retries_and_isolates_panics(pool: PgPool) {
    let flaky_calls = Arc::new(AtomicUsize::new(0));
    let calls = flaky_calls.clone();
    let registry = Registry::new()
        .register("ok", |_| async { Ok(()) })
        .register("twice_then_ok", move |_| {
            let calls = calls.clone();
            async move {
                if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                    Err("not yet".into())
                } else {
                    Ok(())
                }
            }
        })
        .register("bad", |_| async {
            Err(JobError::permanent("never going to work"))
        })
        .register("boom", |_| async { panic!("handler bug") });

    for kind in ["ok", "twice_then_ok", "bad", "boom", "unknown"] {
        let mut j = NewJob::new(kind, json!({}));
        j.max_attempts = 3;
        store::enqueue(&pool, &j).await.unwrap();
    }

    let stop = CancellationToken::new();
    let w = tokio::spawn(
        Worker::new(pool.clone(), registry, fast_cfg()).run(stop.clone(), Duration::from_secs(1)),
    );
    wait_until(
        &pool,
        "select count(*) from jobs where state in ('succeeded','dead')",
        5,
    )
    .await;
    stop.cancel();
    w.await.unwrap();

    let rows: Vec<(String, JobState, i32)> =
        sqlx::query_as("select kind, state, attempts from jobs order by kind")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        vec![
            ("bad".into(), JobState::Dead, 1),
            ("boom".into(), JobState::Dead, 3),
            ("ok".into(), JobState::Succeeded, 1),
            ("twice_then_ok".into(), JobState::Succeeded, 3),
            ("unknown".into(), JobState::Dead, 1),
        ]
    );
}

#[sqlx::test]
async fn crashed_worker_jobs_get_picked_up(pool: PgPool) {
    store::enqueue(&pool, &NewJob::new("slow", json!({})))
        .await
        .unwrap();

    // worker one takes the job and hangs forever. aborting its task is as
    // close as a test gets to kill -9: no drain, no hand back, no heartbeats
    let hang = Registry::new().register("slow", |_| async {
        std::future::pending::<()>().await;
        Ok(())
    });
    let doomed = tokio::spawn(
        Worker::new(pool.clone(), hang, fast_cfg()).run(CancellationToken::new(), Duration::ZERO),
    );
    wait_until(
        &pool,
        "select count(*) from jobs where state = 'running'",
        1,
    )
    .await;
    doomed.abort();

    let ok = Registry::new().register("slow", |_| async { Ok(()) });
    let stop = CancellationToken::new();
    let w = tokio::spawn(
        Worker::new(pool.clone(), ok, fast_cfg()).run(stop.clone(), Duration::from_secs(1)),
    );
    wait_until(
        &pool,
        "select count(*) from jobs where state = 'succeeded'",
        1,
    )
    .await;
    stop.cancel();
    w.await.unwrap();

    let attempts: i32 = sqlx::query_scalar("select attempts from jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(attempts, 2);
}

#[sqlx::test]
async fn handler_hears_about_a_lost_lease(pool: PgPool) {
    store::enqueue(&pool, &NewJob::new("long", json!({})))
        .await
        .unwrap();
    let noticed = Arc::new(AtomicUsize::new(0));
    let n = noticed.clone();
    let registry = Registry::new().register("long", move |ctx| {
        let n = n.clone();
        async move {
            ctx.lease_lost.cancelled().await;
            n.fetch_add(1, Ordering::SeqCst);
            Err("gave up".into())
        }
    });
    let stop = CancellationToken::new();
    let w = tokio::spawn(
        Worker::new(pool.clone(), registry, fast_cfg()).run(stop.clone(), Duration::from_secs(1)),
    );
    wait_until(
        &pool,
        "select count(*) from jobs where state = 'running'",
        1,
    )
    .await;

    // someone else steals the job out from under us
    sqlx::query("update jobs set lease_id = gen_random_uuid()")
        .execute(&pool)
        .await
        .unwrap();
    for _ in 0..40 {
        if noticed.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(noticed.load(Ordering::SeqCst), 1);
    // and our late "gave up" must not have overwritten the thief's claim
    let state: JobState = sqlx::query_scalar("select state from jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, JobState::Running);
    stop.cancel();
    w.await.unwrap();
}

#[sqlx::test]
async fn shutdown_hands_back_jobs_that_outlive_the_drain(pool: PgPool) {
    store::enqueue(&pool, &NewJob::new("forever", json!({})))
        .await
        .unwrap();
    let registry = Registry::new().register("forever", |_| async {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Ok(())
    });
    let mut cfg = fast_cfg();
    cfg.lease = Duration::from_secs(60);
    let stop = CancellationToken::new();
    let w = tokio::spawn(
        Worker::new(pool.clone(), registry, cfg).run(stop.clone(), Duration::from_millis(200)),
    );
    wait_until(
        &pool,
        "select count(*) from jobs where state = 'running'",
        1,
    )
    .await;
    stop.cancel();
    w.await.unwrap();

    let (state, err): (JobState, Option<String>) =
        sqlx::query_as("select state, last_error from jobs")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        state,
        JobState::Queued,
        "should be ready for the next worker, not stuck until lease expiry"
    );
    assert!(err.unwrap().contains("shut down"));
}

#[sqlx::test]
async fn schedules_fire_once_per_slot_across_tickers(pool: PgPool) {
    let spec: ScheduleSpec =
        serde_json::from_value(json!({"cron": "* * * * *", "kind": "report"})).unwrap();
    schedule::upsert(&pool, "minutely", &spec).await.unwrap();
    sqlx::query("update schedules set next_run_at = now() - interval '1 second'")
        .execute(&pool)
        .await
        .unwrap();

    let mut ticks = Vec::new();
    for _ in 0..6 {
        let pool = pool.clone();
        ticks.push(tokio::spawn(
            async move { schedule::tick(&pool).await.unwrap() },
        ));
    }
    let mut fired = 0;
    for t in ticks {
        fired += t.await.unwrap();
    }
    assert_eq!(fired, 1);
    let jobs: i64 = sqlx::query_scalar("select count(*) from jobs where kind = 'report'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 1);
    let next_in_future: bool = sqlx::query_scalar("select next_run_at > now() from schedules")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(next_in_future);
}
