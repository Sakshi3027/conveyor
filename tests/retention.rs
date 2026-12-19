use chrono::{TimeZone, Utc};
use conveyor::job::{JobState, NewJob};
use conveyor::retention::{self, Retention};
use conveyor::{store, workflow};
use serde_json::json;
use sqlx::PgPool;
use std::time::Duration;

const LEASE: Duration = Duration::from_secs(30);

fn r() -> Retention {
    Retention {
        archive_after: Duration::from_secs(3600),
        keep_history: Duration::from_secs(30 * 86400),
        batch: 2,
    }
}

async fn finish_all(pool: &PgPool) {
    while let Some(j) = store::claim(pool, "default", "t", 1, LEASE)
        .await
        .unwrap()
        .pop()
    {
        store::complete(pool, j.id, j.lease_id.unwrap())
            .await
            .unwrap();
    }
}

async fn age(pool: &PgPool, hours: i32) {
    sqlx::query("update jobs set finished_at = finished_at - $1 * interval '1 hour' where finished_at is not null")
        .bind(hours)
        .execute(pool)
        .await
        .unwrap();
}

#[sqlx::test]
async fn old_finished_jobs_move_to_history_and_stay_readable(pool: PgPool) {
    let ids: Vec<_> = (0..5)
        .map(|_| NewJob::new("noop", json!({})))
        .collect::<Vec<_>>();
    store::enqueue_batch(&pool, &ids).await.unwrap();
    finish_all(&pool).await;
    age(&pool, 2).await;
    // a fresh one that's too young to move, and one still queued
    let young = store::enqueue(&pool, &NewJob::new("noop", json!({})))
        .await
        .unwrap()
        .job()
        .id;
    finish_all(&pool).await;
    let queued = store::enqueue(&pool, &NewJob::new("noop", json!({})))
        .await
        .unwrap()
        .job()
        .id;

    retention::ensure_partitions(&pool, Utc::now())
        .await
        .unwrap();
    // batch of 2 means tick has to loop to get all five
    assert_eq!(retention::tick(&pool, &r()).await.unwrap(), 5);

    let live: i64 = sqlx::query_scalar("select count(*) from jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(live, 2);
    let in_default: i64 = sqlx::query_scalar("select count(*) from jobs_history_default")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        in_default, 0,
        "monthly partitions should have caught everything"
    );

    let moved: uuid::Uuid = sqlx::query_scalar("select id from jobs_history limit 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        store::get(&pool, moved).await.unwrap().state,
        JobState::Succeeded
    );
    assert_eq!(
        store::get(&pool, young).await.unwrap().state,
        JobState::Succeeded
    );
    assert_eq!(
        store::get(&pool, queued).await.unwrap().state,
        JobState::Queued
    );
}

#[sqlx::test]
async fn steps_of_a_running_workflow_stay_put(pool: PgPool) {
    let wf: workflow::NewWorkflow = serde_json::from_value(json!({"name": "w", "steps": [
        {"key": "a", "kind": "noop"}, {"key": "b", "kind": "noop", "depends_on": ["a"]}
    ]}))
    .unwrap();
    let id = workflow::create(&pool, &wf).await.unwrap().workflow.id;
    // finish a only, then make it look old
    let a = store::claim(&pool, "default", "t", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    store::complete(&pool, a.id, a.lease_id.unwrap())
        .await
        .unwrap();
    age(&pool, 5).await;
    assert_eq!(
        retention::tick(&pool, &r()).await.unwrap(),
        0,
        "b still needs a"
    );

    finish_all(&pool).await;
    age(&pool, 5).await;
    assert_eq!(retention::tick(&pool, &r()).await.unwrap(), 2);
    let view = workflow::get(&pool, id).await.unwrap();
    assert_eq!(view.workflow.state, "succeeded");
    assert_eq!(
        view.steps.len(),
        2,
        "archived steps still show up on the workflow"
    );
}

#[sqlx::test]
async fn expired_partitions_are_dropped_whole(pool: PgPool) {
    let long_ago = Utc.with_ymd_and_hms(2025, 3, 15, 0, 0, 0).unwrap();
    retention::ensure_partitions(&pool, long_ago).await.unwrap();
    retention::ensure_partitions(&pool, Utc::now())
        .await
        .unwrap();
    let dropped = retention::drop_expired(&pool, &r(), Utc::now())
        .await
        .unwrap();
    for m in [
        "jobs_history_y2025m02",
        "jobs_history_y2025m03",
        "jobs_history_y2025m04",
        "jobs_history_y2025m05",
    ] {
        assert!(
            dropped.contains(&m.to_string()),
            "{m} should have gone, dropped {dropped:?}"
        );
    }
    let left: i64 = sqlx::query_scalar(
        "select count(*) from pg_inherits i join pg_class p on p.oid = i.inhparent where p.relname = 'jobs_history'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(left, 5, "current four months plus default");
}

#[sqlx::test]
async fn only_one_process_does_maintenance_at_a_time(pool: PgPool) {
    let mut holder = pool.acquire().await.unwrap();
    sqlx::query("select pg_advisory_lock(x'636f6e766579'::bigint)")
        .execute(&mut *holder)
        .await
        .unwrap();
    store::enqueue(&pool, &NewJob::new("noop", json!({})))
        .await
        .unwrap();
    finish_all(&pool).await;
    age(&pool, 5).await;
    assert_eq!(
        retention::tick(&pool, &r()).await.unwrap(),
        0,
        "someone else holds the lock"
    );
    sqlx::query("select pg_advisory_unlock(x'636f6e766579'::bigint)")
        .execute(&mut *holder)
        .await
        .unwrap();
    assert_eq!(retention::tick(&pool, &r()).await.unwrap(), 1);
}
