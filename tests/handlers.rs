//! cancelling running jobs, results flowing between workflow steps, and
//! exactly-once side effects through JobCtx::transaction.
use conveyor::job::{JobState, NewJob};
use conveyor::worker::{Registry, Worker, WorkerConfig};
use conveyor::{demo, store, workflow};
use serde_json::json;
use sqlx::PgPool;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

fn cfg() -> WorkerConfig {
    WorkerConfig {
        concurrency: 4,
        poll_interval: Duration::from_millis(50),
        lease: Duration::from_millis(600),
        reap_interval: Duration::from_millis(100),
        cancel_grace: Duration::from_millis(300),
        ..Default::default()
    }
}

async fn state(pool: &PgPool, id: uuid::Uuid) -> JobState {
    store::get(pool, id).await.unwrap().state
}

async fn wait_for(pool: &PgPool, id: uuid::Uuid, want: JobState) {
    for _ in 0..200 {
        if state(pool, id).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "job never got to {want:?}, it's {:?}",
        state(pool, id).await
    );
}

fn start(pool: &PgPool, registry: Registry) -> (CancellationToken, tokio::task::JoinHandle<()>) {
    let stop = CancellationToken::new();
    let h = tokio::spawn(
        Worker::new(pool.clone(), registry, cfg()).run(stop.clone(), Duration::from_secs(1)),
    );
    (stop, h)
}

#[sqlx::test]
async fn cancelling_a_running_job_stops_it_quickly(pool: PgPool) {
    let id = store::enqueue(&pool, &NewJob::new("countdown", json!({"ticks": 600})))
        .await
        .unwrap()
        .job()
        .id;
    let (stop, w) = start(&pool, demo::registry());
    wait_for(&pool, id, JobState::Running).await;

    let t = Instant::now();
    store::cancel(&pool, id).await.unwrap();
    wait_for(&pool, id, JobState::Cancelled).await;
    // the notification gets there well before a heartbeat would (200ms here)
    assert!(
        t.elapsed() < Duration::from_millis(400),
        "took {:?}",
        t.elapsed()
    );
    stop.cancel();
    w.await.unwrap();
}

#[sqlx::test]
async fn a_handler_that_ignores_cancel_is_aborted_after_the_grace(pool: PgPool) {
    let id = store::enqueue(&pool, &NewJob::new("stubborn", json!({})))
        .await
        .unwrap()
        .job()
        .id;
    let registry = Registry::new().register("stubborn", |_| async {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Ok(())
    });
    let (stop, w) = start(&pool, registry);
    wait_for(&pool, id, JobState::Running).await;
    store::cancel(&pool, id).await.unwrap();
    wait_for(&pool, id, JobState::Cancelled).await;
    stop.cancel();
    w.await.unwrap();
}

#[sqlx::test]
async fn workflow_steps_read_their_parents_results(pool: PgPool) {
    let wf: workflow::NewWorkflow = serde_json::from_value(json!({"name": "add", "steps": [
        {"key": "a", "kind": "emit", "payload": {"value": 2}},
        {"key": "b", "kind": "emit", "payload": {"value": 40}},
        {"key": "total", "kind": "sum", "depends_on": ["a", "b"]},
    ]}))
    .unwrap();
    let id = workflow::create(&pool, &wf).await.unwrap().workflow.id;
    let (stop, w) = start(&pool, demo::registry());
    for _ in 0..200 {
        if workflow::get(&pool, id).await.unwrap().workflow.state == "succeeded" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    stop.cancel();
    w.await.unwrap();
    let total = workflow::get(&pool, id)
        .await
        .unwrap()
        .steps
        .into_iter()
        .find(|j| j.step.as_deref() == Some("total"))
        .unwrap();
    assert_eq!(total.result, Some(json!({"value": 42.0, "from": 2})));
}

/// a worker dies after writing its effect but before the job is marked done.
/// the job runs again on another worker. with the effect inside the job's
/// transaction it lands once; written the obvious way it lands twice.
async fn crash_mid_job(pool: &PgPool, kind: &str) -> i64 {
    let id = store::enqueue(
        pool,
        &NewJob::new(kind, json!({"cents": 500, "think_ms": 60_000})),
    )
    .await
    .unwrap()
    .job()
    .id;
    let doomed = tokio::spawn(
        Worker::new(pool.clone(), demo::registry(), cfg())
            .run(CancellationToken::new(), Duration::ZERO),
    );
    // wait until the effect is written (or, for the safe one, until it's
    // sitting inside the open transaction)
    tokio::time::sleep(Duration::from_millis(300)).await;
    doomed.abort();
    let _ = doomed.await;

    // second worker, same job, this time it gets to finish
    sqlx::query("update jobs set payload = jsonb_set(payload, '{think_ms}', '0') where id = $1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    let (stop, w) = start(pool, demo::registry());
    wait_for(pool, id, JobState::Succeeded).await;
    stop.cancel();
    w.await.unwrap();

    assert_eq!(store::get(pool, id).await.unwrap().attempts, 2);
    sqlx::query_scalar("select count(*) from demo_effects where job_id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test]
async fn effect_in_the_job_transaction_applies_once_across_a_crash(pool: PgPool) {
    assert_eq!(crash_mid_job(&pool, "transfer").await, 1);
}

#[sqlx::test]
async fn effect_outside_the_job_transaction_applies_twice(pool: PgPool) {
    // this is the bug the safe handler exists to avoid
    assert_eq!(crash_mid_job(&pool, "transfer_naive").await, 2);
}

#[sqlx::test]
async fn effect_is_rolled_back_if_the_lease_is_gone_at_commit(pool: PgPool) {
    let id = store::enqueue(
        &pool,
        &NewJob::new("transfer", json!({"cents": 100, "think_ms": 400})),
    )
    .await
    .unwrap()
    .job()
    .id;
    let mut c = cfg();
    c.lease = Duration::from_secs(30);
    let stop = CancellationToken::new();
    let w = tokio::spawn(
        Worker::new(pool.clone(), demo::registry(), c).run(stop.clone(), Duration::from_secs(1)),
    );
    wait_for(&pool, id, JobState::Running).await;
    // another worker took over while this one was thinking
    sqlx::query("update jobs set lease_id = gen_random_uuid() where id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(700)).await;
    stop.cancel();
    w.await.unwrap();

    let applied: i64 = sqlx::query_scalar("select count(*) from demo_effects")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(applied, 0);
}
