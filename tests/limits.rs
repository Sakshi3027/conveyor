use conveyor::job::NewJob;
use conveyor::limits::{self, LimitSpec};
use conveyor::worker::{Worker, WorkerConfig};
use conveyor::{demo, store};
use serde_json::json;
use sqlx::PgPool;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

#[sqlx::test]
async fn bucket_hands_out_exactly_burst_tokens_to_a_crowd(pool: PgPool) {
    limits::set(
        &pool,
        "emails",
        &LimitSpec {
            per_second: 0.001,
            burst: Some(10.0),
        },
    )
    .await
    .unwrap();
    let mut tasks = Vec::new();
    for _ in 0..50 {
        let pool = pool.clone();
        tasks.push(tokio::spawn(async move {
            limits::take(&pool, "emails").await.unwrap().is_none()
        }));
    }
    let mut granted = 0;
    for t in tasks {
        granted += t.await.unwrap() as i32;
    }
    assert_eq!(granted, 10);
    // unlimited kinds always go
    assert!(limits::take(&pool, "anything_else")
        .await
        .unwrap()
        .is_none());
}

#[sqlx::test]
async fn workers_together_stay_under_the_limit(pool: PgPool) {
    limits::set(
        &pool,
        "noop",
        &LimitSpec {
            per_second: 20.0,
            burst: Some(5.0),
        },
    )
    .await
    .unwrap();
    let jobs: Vec<_> = (0..60).map(|_| NewJob::new("noop", json!({}))).collect();
    store::enqueue_batch(&pool, &jobs).await.unwrap();

    // three workers, plenty of slots each: without the limit 60 noops take a few ms
    let stop = CancellationToken::new();
    let mut ws = Vec::new();
    for _ in 0..3 {
        let cfg = WorkerConfig {
            concurrency: 16,
            poll_interval: Duration::from_millis(20),
            ..Default::default()
        };
        ws.push(tokio::spawn(
            Worker::new(pool.clone(), demo::registry(), cfg)
                .run(stop.clone(), Duration::from_secs(1)),
        ));
    }
    let t = Instant::now();
    loop {
        let done: i64 = sqlx::query_scalar("select count(*) from jobs where state = 'succeeded'")
            .fetch_one(&pool)
            .await
            .unwrap();
        if done == 60 {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(10), "stuck at {done}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let took = t.elapsed().as_secs_f64();
    stop.cancel();
    for w in ws {
        w.await.unwrap();
    }
    // 5 right away from the burst, the other 55 at 20/s: about 2.75s
    assert!(
        took > 2.4,
        "finished in {took:.2}s, faster than the limit allows"
    );
    let max_attempts: i32 = sqlx::query_scalar("select max(attempts) from jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(max_attempts, 1, "being throttled must not use up attempts");
}
