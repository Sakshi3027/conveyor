//! property tests: proptest throws random sequences of operations at the store
//! (enqueue, claim, complete, fail, heartbeat, expire + reap, cancel, release,
//! retry) from several pretend workers, some of them holding stale leases, and
//! checks after every step that the queue's rules still hold. when something
//! breaks, proptest shrinks the sequence to the shortest one that still breaks.
use conveyor::job::{JobState, NewJob};
use conveyor::store;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use serde_json::json;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
enum Op {
    Enqueue { max_attempts: i32 },
    Claim { worker: u8, n: i64 },
    Complete { h: usize },
    Fail { h: usize, retry: bool },
    Heartbeat { h: usize },
    ExpireAndReap,
    Cancel { j: usize },
    Release { worker: u8 },
    Retry { j: usize },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => (1..4i32).prop_map(|max_attempts| Op::Enqueue { max_attempts }),
        4 => (0..3u8, 1..3i64).prop_map(|(worker, n)| Op::Claim { worker, n }),
        3 => (0..16usize).prop_map(|h| Op::Complete { h }),
        3 => ((0..16usize), any::<bool>()).prop_map(|(h, retry)| Op::Fail { h, retry }),
        1 => (0..16usize).prop_map(|h| Op::Heartbeat { h }),
        1 => Just(Op::ExpireAndReap),
        1 => (0..16usize).prop_map(|j| Op::Cancel { j }),
        1 => (0..3u8).prop_map(|worker| Op::Release { worker }),
        1 => (0..16usize).prop_map(|j| Op::Retry { j }),
    ]
}

/// a lease some worker got from a claim. it may be stale by the time it's used,
/// and that's the point
#[derive(Debug, Clone)]
struct Handle {
    job: Uuid,
    lease: Uuid,
}

#[derive(Debug, sqlx::FromRow)]
struct Row {
    id: Uuid,
    state: JobState,
    attempts: i32,
    max_attempts: i32,
    lease_id: Option<Uuid>,
    lease_expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

async fn snapshot(pool: &PgPool) -> HashMap<Uuid, Row> {
    sqlx::query_as::<_, Row>(
        "select id, state, attempts, max_attempts, lease_id, lease_expires_at from jobs",
    )
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|r| (r.id, r))
    .collect()
}

macro_rules! check {
    ($cond:expr, $($msg:tt)*) => {
        if !$cond {
            return Err(TestCaseError::fail(format!($($msg)*)));
        }
    };
}

async fn run_case(pool: &PgPool, ops: Vec<Op>) -> Result<(), TestCaseError> {
    sqlx::query("truncate jobs cascade")
        .execute(pool)
        .await
        .unwrap();
    let mut jobs: Vec<Uuid> = Vec::new();
    let mut handles: Vec<Handle> = Vec::new();
    let mut succeeded: HashSet<Uuid> = HashSet::new();

    for op in ops {
        let before = snapshot(pool).await;
        // does this handle still own its job right now?
        let owns = |h: &Handle| {
            before
                .get(&h.job)
                .is_some_and(|r| r.state == JobState::Running && r.lease_id == Some(h.lease))
        };
        match op {
            Op::Enqueue { max_attempts } => {
                let mut j = NewJob::new("p", json!({}));
                j.max_attempts = max_attempts;
                jobs.push(store::enqueue(pool, &j).await.unwrap().job().id);
            }
            Op::Claim { worker, n } => {
                let got = store::claim(pool, "default", &format!("w{worker}"), n, LEASE)
                    .await
                    .unwrap();
                for j in got {
                    let was = &before[&j.id];
                    check!(
                        was.state == JobState::Queued,
                        "claimed {} while it was {:?}",
                        j.id,
                        was.state
                    );
                    check!(
                        j.attempts == was.attempts + 1,
                        "claim must count an attempt"
                    );
                    handles.push(Handle {
                        job: j.id,
                        lease: j.lease_id.unwrap(),
                    });
                }
            }
            Op::Complete { h } if !handles.is_empty() => {
                let h = &handles[h % handles.len()];
                let ok = store::complete(pool, h.job, h.lease).await.unwrap();
                check!(
                    ok == owns(h),
                    "complete returned {ok} but the handle owned the job: {}",
                    owns(h)
                );
                if ok {
                    succeeded.insert(h.job);
                }
            }
            Op::Fail { h, retry } if !handles.is_empty() => {
                let h = &handles[h % handles.len()];
                let delay = retry.then_some(Duration::ZERO);
                let ok = store::fail(pool, h.job, h.lease, "x", delay).await.unwrap();
                check!(ok == owns(h), "fail returned {ok}, owned {}", owns(h));
            }
            Op::Heartbeat { h } if !handles.is_empty() => {
                let h = &handles[h % handles.len()];
                let ok = store::heartbeat(pool, h.job, h.lease, LEASE).await.unwrap();
                check!(ok == owns(h), "heartbeat returned {ok}, owned {}", owns(h));
            }
            Op::ExpireAndReap => {
                sqlx::query("update jobs set lease_expires_at = now() - interval '1 second' where state = 'running'")
                    .execute(pool)
                    .await
                    .unwrap();
                store::reap_expired(pool).await.unwrap();
            }
            Op::Cancel { j } if !jobs.is_empty() => {
                let _ = store::cancel(pool, jobs[j % jobs.len()]).await;
            }
            Op::Release { worker } => {
                store::release_worker(pool, &format!("w{worker}"))
                    .await
                    .unwrap();
            }
            Op::Retry { j } if !jobs.is_empty() => {
                let id = jobs[j % jobs.len()];
                let r = store::retry(pool, id).await;
                check!(
                    r.is_ok() == (before[&id].state == JobState::Dead),
                    "retry only works on dead jobs"
                );
            }
            _ => {}
        }

        // the rules, checked after every single step
        let now = snapshot(pool).await;
        check!(
            now.len() == jobs.len(),
            "jobs went missing: {} of {}",
            now.len(),
            jobs.len()
        );
        let mut leases = HashSet::new();
        for r in now.values() {
            check!(
                r.attempts >= 0 && r.attempts <= r.max_attempts,
                "attempts {} out of 0..={}",
                r.attempts,
                r.max_attempts
            );
            if r.state == JobState::Running {
                check!(
                    r.lease_id.is_some() && r.lease_expires_at.is_some(),
                    "running job {} without a lease",
                    r.id
                );
                check!(
                    leases.insert(r.lease_id.unwrap()),
                    "two running jobs share a lease"
                );
            } else {
                check!(
                    r.lease_id.is_none(),
                    "{:?} job {} still holds a lease",
                    r.state,
                    r.id
                );
            }
            if r.state == JobState::Dead {
                // dead means out of attempts or told not to retry; never "has attempts and wasn't asked to stop"
                check!(r.attempts >= 1, "dead job {} never ran", r.id);
            }
        }
        for id in &succeeded {
            check!(
                now[id].state == JobState::Succeeded,
                "succeeded job {id} changed to {:?}",
                now[id].state
            );
        }
    }
    Ok(())
}

#[test]
fn the_store_keeps_its_rules_under_random_operations() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    // own database, so this can run next to the other tests
    let db = format!("conveyor_props_{}", std::process::id());
    let pool = rt.block_on(async {
        let admin = PgPool::connect(&url).await.unwrap();
        sqlx::query(&format!("drop database if exists {db}"))
            .execute(&admin)
            .await
            .unwrap();
        sqlx::query(&format!("create database {db}"))
            .execute(&admin)
            .await
            .unwrap();
        let base = url.rsplit_once('/').unwrap().0;
        conveyor::db::connect(&format!("{base}/{db}"), 4)
            .await
            .unwrap()
    });

    let cases: u32 = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
    let mut runner = TestRunner::new(Config {
        cases,
        ..Config::default()
    });
    let result = runner.run(&prop::collection::vec(op(), 1..60), |ops| {
        rt.block_on(run_case(&pool, ops))
    });

    rt.block_on(async {
        pool.close().await;
        let admin = PgPool::connect(&url).await.unwrap();
        let _ = sqlx::query(&format!("drop database {db} with (force)"))
            .execute(&admin)
            .await;
    });
    if let Err(e) = result {
        panic!("{e}");
    }
}
