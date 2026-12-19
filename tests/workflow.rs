use conveyor::job::JobState;
use conveyor::store;
use conveyor::workflow::{self, NewWorkflow};
use serde_json::json;
use sqlx::PgPool;
use std::collections::HashMap;
use std::time::Duration;

const LEASE: Duration = Duration::from_secs(30);

fn spec(v: serde_json::Value) -> NewWorkflow {
    serde_json::from_value(v).unwrap()
}

async fn states(pool: &PgPool, id: uuid::Uuid) -> (String, HashMap<String, JobState>) {
    let wf = workflow::get(pool, id).await.unwrap();
    let steps = wf
        .steps
        .into_iter()
        .map(|j| (j.step.unwrap(), j.state))
        .collect();
    (wf.workflow.state, steps)
}

/// claim and finish every job of `kind` that is currently runnable
async fn finish(pool: &PgPool, step: &str, ok: bool) {
    let jobs = store::claim(pool, "default", "t", 100, LEASE)
        .await
        .unwrap();
    for j in jobs {
        let lease = j.lease_id.unwrap();
        if j.step.as_deref() == Some(step) {
            if ok {
                store::complete(pool, j.id, lease).await.unwrap();
            } else {
                store::fail(pool, j.id, lease, "broke", None).await.unwrap();
            }
        } else {
            // not the one we're after, put it back untouched
            sqlx::query("update jobs set state = 'queued', attempts = attempts - 1, lease_id = null where id = $1")
                .bind(j.id)
                .execute(pool)
                .await
                .unwrap();
        }
    }
}

fn diamond() -> NewWorkflow {
    spec(json!({"name": "diamond", "steps": [
        {"key": "a", "kind": "noop"},
        {"key": "b", "kind": "noop", "depends_on": ["a"]},
        {"key": "c", "kind": "noop", "depends_on": ["a"]},
        {"key": "d", "kind": "noop", "depends_on": ["b", "c"]},
    ]}))
}

#[sqlx::test]
async fn diamond_runs_in_order(pool: PgPool) {
    let id = workflow::create(&pool, &diamond())
        .await
        .unwrap()
        .workflow
        .id;
    let (_, s) = states(&pool, id).await;
    assert_eq!(s["a"], JobState::Queued);
    assert_eq!(s["d"], JobState::Blocked);

    finish(&pool, "a", true).await;
    let (_, s) = states(&pool, id).await;
    assert_eq!(
        (s["b"], s["c"], s["d"]),
        (JobState::Queued, JobState::Queued, JobState::Blocked)
    );

    finish(&pool, "b", true).await;
    assert_eq!(
        states(&pool, id).await.1["d"],
        JobState::Blocked,
        "d still waits on c"
    );

    finish(&pool, "c", true).await;
    assert_eq!(states(&pool, id).await.1["d"], JobState::Queued);

    finish(&pool, "d", true).await;
    assert_eq!(states(&pool, id).await.0, "succeeded");
}

/// the nasty one: b and c finish at the same instant in separate
/// transactions. without the workflow row lock in the trigger, each sees the
/// other as still running and d is never unblocked.
#[sqlx::test]
async fn parents_finishing_together_still_unblock_child(pool: PgPool) {
    for _ in 0..25 {
        let id = workflow::create(&pool, &diamond())
            .await
            .unwrap()
            .workflow
            .id;
        finish(&pool, "a", true).await;

        let jobs = store::claim(&pool, "default", "t", 10, LEASE)
            .await
            .unwrap();
        let mut both = Vec::new();
        for j in jobs.into_iter().filter(|j| j.workflow_id == Some(id)) {
            let pool = pool.clone();
            both.push(tokio::spawn(async move {
                store::complete(&pool, j.id, j.lease_id.unwrap())
                    .await
                    .unwrap()
            }));
        }
        assert_eq!(both.len(), 2);
        for t in both {
            assert!(t.await.unwrap());
        }
        assert_eq!(states(&pool, id).await.1["d"], JobState::Queued);
        finish(&pool, "d", true).await;
    }
}

#[sqlx::test]
async fn failure_cancels_everything_downstream_and_retry_restores_it(pool: PgPool) {
    let wf = spec(json!({"name": "etl", "steps": [
        {"key": "extract", "kind": "noop"},
        {"key": "transform", "kind": "noop", "depends_on": ["extract"], "max_attempts": 1},
        {"key": "load", "kind": "noop", "depends_on": ["transform"]},
        {"key": "notify", "kind": "noop", "depends_on": ["load"]},
        {"key": "audit", "kind": "noop", "depends_on": ["extract"]},
    ]}));
    let id = workflow::create(&pool, &wf).await.unwrap().workflow.id;
    finish(&pool, "extract", true).await;
    finish(&pool, "transform", false).await;

    let (state, s) = states(&pool, id).await;
    assert_eq!(s["transform"], JobState::Dead);
    assert_eq!(
        (s["load"], s["notify"]),
        (JobState::Cancelled, JobState::Cancelled)
    );
    // a sibling branch that didn't depend on the failure carries on
    assert_eq!(s["audit"], JobState::Queued);
    assert_eq!(state, "running");

    finish(&pool, "audit", true).await;
    assert_eq!(states(&pool, id).await.0, "failed");

    // fix whatever broke and retry the dead step: the cancelled tail comes back
    let dead = workflow::get(&pool, id)
        .await
        .unwrap()
        .steps
        .into_iter()
        .find(|j| j.step.as_deref() == Some("transform"))
        .unwrap();
    store::retry(&pool, dead.id).await.unwrap();
    let (state, s) = states(&pool, id).await;
    assert_eq!(state, "running");
    assert_eq!(
        (s["load"], s["notify"]),
        (JobState::Blocked, JobState::Blocked)
    );

    for step in ["transform", "load", "notify"] {
        finish(&pool, step, true).await;
    }
    assert_eq!(states(&pool, id).await.0, "succeeded");
}

#[sqlx::test]
async fn rejects_bad_graphs_without_writing_anything(pool: PgPool) {
    let cyclic = spec(json!({"name": "loop", "steps": [
        {"key": "a", "kind": "noop", "depends_on": ["b"]},
        {"key": "b", "kind": "noop", "depends_on": ["a"]},
    ]}));
    assert!(workflow::create(&pool, &cyclic).await.is_err());
    let n: i64 = sqlx::query_scalar("select count(*) from workflows")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0);
}
