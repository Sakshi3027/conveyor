//! store level tests against a real postgres. #[sqlx::test] gives every test
//! its own fresh database with the migrations applied.
use conveyor::job::{JobState, NewJob};
use conveyor::store::{self, Enqueued};
use serde_json::json;
use sqlx::PgPool;
use std::collections::HashSet;
use std::time::Duration;

const LEASE: Duration = Duration::from_secs(30);

fn job(kind: &str) -> NewJob {
    NewJob::new(kind, json!({}))
}

async fn force_expire(pool: &PgPool) {
    sqlx::query(
        "update jobs set lease_expires_at = now() - interval '1 second' where state = 'running'",
    )
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test]
async fn concurrent_claimers_never_share_a_job(pool: PgPool) {
    let batch: Vec<_> = (0..500).map(|_| job("noop")).collect();
    store::enqueue_batch(&pool, &batch).await.unwrap();

    let mut tasks = Vec::new();
    for w in 0..8 {
        let pool = pool.clone();
        tasks.push(tokio::spawn(async move {
            let mut mine = Vec::new();
            loop {
                let got = store::claim(&pool, "default", &format!("w{w}"), 7, LEASE)
                    .await
                    .unwrap();
                if got.is_empty() {
                    return mine;
                }
                mine.extend(got.into_iter().map(|j| j.id));
            }
        }));
    }
    let mut seen = HashSet::new();
    for t in tasks {
        for id in t.await.unwrap() {
            assert!(seen.insert(id), "job {id} claimed twice");
        }
    }
    assert_eq!(seen.len(), 500);
}

#[sqlx::test]
async fn stale_lease_cannot_finish_a_reclaimed_job(pool: PgPool) {
    store::enqueue(&pool, &job("noop")).await.unwrap();
    let first = store::claim(&pool, "default", "slow", 1, LEASE)
        .await
        .unwrap()
        .remove(0);

    // first worker freezes, its lease runs out, someone else picks the job up
    force_expire(&pool).await;
    assert_eq!(store::reap_expired(&pool).await.unwrap(), 1);
    let second = store::claim(&pool, "default", "fresh", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(first.id, second.id);
    assert_eq!(second.attempts, 2);

    // the frozen worker wakes up and tries to report. it must be ignored
    let old = first.lease_id.unwrap();
    assert!(!store::complete(&pool, first.id, old).await.unwrap());
    assert!(!store::fail(&pool, first.id, old, "late", None)
        .await
        .unwrap());
    assert!(!store::heartbeat(&pool, first.id, old, LEASE).await.unwrap());
    assert_eq!(
        store::get(&pool, first.id).await.unwrap().state,
        JobState::Running
    );

    assert!(store::complete(&pool, second.id, second.lease_id.unwrap())
        .await
        .unwrap());
    assert_eq!(
        store::get(&pool, first.id).await.unwrap().state,
        JobState::Succeeded
    );
}

#[sqlx::test]
async fn retries_until_out_of_attempts(pool: PgPool) {
    let mut j = job("flaky");
    j.max_attempts = 3;
    let id = store::enqueue(&pool, &j).await.unwrap().job().id;

    for attempt in 1..=3 {
        let c = store::claim(&pool, "default", "w", 1, LEASE)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(c.attempts, attempt);
        store::fail(&pool, id, c.lease_id.unwrap(), "nope", Some(Duration::ZERO))
            .await
            .unwrap();
    }
    let dead = store::get(&pool, id).await.unwrap();
    assert_eq!(dead.state, JobState::Dead);
    assert_eq!(dead.last_error.as_deref(), Some("nope"));

    // a person looks at it, fixes things, and sends it round again
    let back = store::retry(&pool, id).await.unwrap();
    assert_eq!((back.state, back.attempts), (JobState::Queued, 0));
}

#[sqlx::test]
async fn backoff_delay_keeps_job_out_of_reach(pool: PgPool) {
    let id = store::enqueue(&pool, &job("flaky")).await.unwrap().job().id;
    let c = store::claim(&pool, "default", "w", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    store::fail(
        &pool,
        id,
        c.lease_id.unwrap(),
        "later",
        Some(Duration::from_secs(60)),
    )
    .await
    .unwrap();
    assert!(store::claim(&pool, "default", "w", 1, LEASE)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(store::get(&pool, id).await.unwrap().state, JobState::Queued);
}

#[sqlx::test]
async fn permanent_failure_skips_remaining_attempts(pool: PgPool) {
    let id = store::enqueue(&pool, &job("bad")).await.unwrap().job().id;
    let c = store::claim(&pool, "default", "w", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    store::fail(&pool, id, c.lease_id.unwrap(), "bad payload", None)
        .await
        .unwrap();
    let j = store::get(&pool, id).await.unwrap();
    assert_eq!((j.state, j.attempts), (JobState::Dead, 1));
}

#[sqlx::test]
async fn reaper_kills_job_on_its_last_attempt(pool: PgPool) {
    let mut j = job("noop");
    j.max_attempts = 1;
    let id = store::enqueue(&pool, &j).await.unwrap().job().id;
    store::claim(&pool, "default", "w", 1, LEASE).await.unwrap();
    force_expire(&pool).await;
    store::reap_expired(&pool).await.unwrap();
    let j = store::get(&pool, id).await.unwrap();
    assert_eq!(j.state, JobState::Dead);
    assert!(j.last_error.unwrap().contains("lease expired"));
}

#[sqlx::test]
async fn unique_key_dedupes_only_while_live(pool: PgPool) {
    let mut j = job("report");
    j.unique_key = Some("daily-42".into());
    let a = store::enqueue(&pool, &j).await.unwrap();
    let b = store::enqueue(&pool, &j).await.unwrap();
    assert!(matches!(a, Enqueued::Created(_)));
    assert!(matches!(&b, Enqueued::Existing(x) if x.id == a.job().id));

    // same key on another queue is a different job
    let mut other = j.clone();
    other.queue = "emails".into();
    assert!(matches!(
        store::enqueue(&pool, &other).await.unwrap(),
        Enqueued::Created(_)
    ));

    // once it's done, the key is free again
    let c = store::claim(&pool, "default", "w", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    store::complete(&pool, c.id, c.lease_id.unwrap())
        .await
        .unwrap();
    assert!(matches!(
        store::enqueue(&pool, &j).await.unwrap(),
        Enqueued::Created(_)
    ));
}

#[sqlx::test]
async fn racing_enqueues_with_one_key_make_one_job(pool: PgPool) {
    let mut tasks = Vec::new();
    for _ in 0..20 {
        let pool = pool.clone();
        tasks.push(tokio::spawn(async move {
            let mut j = job("report");
            j.unique_key = Some("same".into());
            store::enqueue(&pool, &j).await.unwrap().job().id
        }));
    }
    let mut ids = HashSet::new();
    for t in tasks {
        ids.insert(t.await.unwrap());
    }
    assert_eq!(ids.len(), 1);
}

#[sqlx::test]
async fn higher_priority_first_then_oldest(pool: PgPool) {
    for (name, p) in [("low", 0), ("high", 10), ("mid", 5), ("high2", 10)] {
        let mut j = job(name);
        j.priority = p;
        store::enqueue(&pool, &j).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut order = Vec::new();
    while let Some(j) = store::claim(&pool, "default", "w", 1, LEASE)
        .await
        .unwrap()
        .pop()
    {
        order.push(j.kind);
    }
    assert_eq!(order, ["high", "high2", "mid", "low"]);
}

#[sqlx::test]
async fn cancel_queued_now_and_running_by_request(pool: PgPool) {
    let a = store::enqueue(&pool, &job("noop")).await.unwrap().job().id;
    assert_eq!(
        store::cancel(&pool, a).await.unwrap().state,
        JobState::Cancelled
    );

    let b = store::enqueue(&pool, &job("noop")).await.unwrap().job().id;
    let c = store::claim(&pool, "default", "w", 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    // still running, but flagged
    let flagged = store::cancel(&pool, b).await.unwrap();
    assert_eq!(flagged.state, JobState::Running);
    assert!(flagged.cancel_requested_at.is_some());
    assert_eq!(
        store::heartbeat_status(&pool, b, c.lease_id.unwrap(), LEASE)
            .await
            .unwrap(),
        store::Beat::CancelRequested
    );
    assert!(store::finish_cancelled(&pool, b, c.lease_id.unwrap())
        .await
        .unwrap());
    assert_eq!(
        store::get(&pool, b).await.unwrap().state,
        JobState::Cancelled
    );

    // finished jobs can't be cancelled
    assert!(matches!(
        store::cancel(&pool, b).await,
        Err(store::StoreError::WrongState(JobState::Cancelled))
    ));
}

#[sqlx::test]
async fn a_cancelled_job_whose_worker_died_is_not_retried(pool: PgPool) {
    let id = store::enqueue(&pool, &job("noop")).await.unwrap().job().id;
    store::claim(&pool, "default", "w", 1, LEASE).await.unwrap();
    store::cancel(&pool, id).await.unwrap();
    force_expire(&pool).await;
    store::reap_expired(&pool).await.unwrap();
    assert_eq!(
        store::get(&pool, id).await.unwrap().state,
        JobState::Cancelled
    );
}

#[sqlx::test]
async fn release_hands_back_a_workers_jobs(pool: PgPool) {
    store::enqueue_batch(&pool, &[job("a"), job("b")])
        .await
        .unwrap();
    store::claim(&pool, "default", "leaving", 2, LEASE)
        .await
        .unwrap();
    assert_eq!(store::release_worker(&pool, "leaving").await.unwrap(), 2);
    assert_eq!(
        store::claim(&pool, "default", "other", 5, LEASE)
            .await
            .unwrap()
            .len(),
        2
    );
}
