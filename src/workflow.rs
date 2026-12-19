//! workflows: a set of jobs with dependencies between them. steps with no
//! dependencies start queued, the rest start blocked. the trigger in
//! migrations/0007 does the moving forward as steps finish.
use crate::job::{Job, JobState};
use crate::store::StoreError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::{HashMap, VecDeque};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct NewWorkflow {
    pub name: String,
    pub steps: Vec<NewStep>,
}

#[derive(Debug, Deserialize)]
pub struct NewStep {
    pub key: String,
    pub kind: String,
    #[serde(default = "default_queue")]
    pub queue: String,
    #[serde(default)]
    pub payload: Option<serde_json::Value>,
    #[serde(default = "default_attempts")]
    pub max_attempts: i32,
    #[serde(default)]
    pub depends_on: Vec<String>,
}

fn default_queue() -> String {
    "default".into()
}

fn default_attempts() -> i32 {
    5
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct Workflow {
    pub id: Uuid,
    pub name: String,
    pub state: String,
    /// step -> the steps it depends on
    pub graph: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct WorkflowView {
    #[serde(flatten)]
    pub workflow: Workflow,
    pub steps: Vec<Job>,
}

/// checks keys are unique, every dependency exists, and there's no cycle.
/// returns the steps in an order where parents come before children.
pub fn validate(steps: &[NewStep]) -> Result<Vec<usize>, StoreError> {
    if steps.is_empty() {
        return Err(StoreError::Invalid(
            "a workflow needs at least one step".into(),
        ));
    }
    let mut index = HashMap::new();
    for (i, s) in steps.iter().enumerate() {
        if s.key.trim().is_empty() || s.kind.trim().is_empty() {
            return Err(StoreError::Invalid(
                "every step needs a key and a kind".into(),
            ));
        }
        if index.insert(s.key.as_str(), i).is_some() {
            return Err(StoreError::Invalid(format!(
                "step key '{}' used twice",
                s.key
            )));
        }
    }
    // kahn's algorithm: whatever is left over at the end sits on a cycle
    let mut waiting = vec![0usize; steps.len()];
    let mut children: Vec<Vec<usize>> = vec![vec![]; steps.len()];
    for (i, s) in steps.iter().enumerate() {
        for d in &s.depends_on {
            let &p = index.get(d.as_str()).ok_or_else(|| {
                StoreError::Invalid(format!("step '{}' depends on unknown step '{d}'", s.key))
            })?;
            if p == i {
                return Err(StoreError::Invalid(format!(
                    "step '{}' depends on itself",
                    s.key
                )));
            }
            waiting[i] += 1;
            children[p].push(i);
        }
    }
    let mut ready: VecDeque<usize> = (0..steps.len()).filter(|&i| waiting[i] == 0).collect();
    let mut order = Vec::with_capacity(steps.len());
    while let Some(i) = ready.pop_front() {
        order.push(i);
        for &c in &children[i] {
            waiting[c] -= 1;
            if waiting[c] == 0 {
                ready.push_back(c);
            }
        }
    }
    if order.len() != steps.len() {
        let stuck: Vec<_> = (0..steps.len())
            .filter(|i| waiting[*i] > 0)
            .map(|i| steps[i].key.as_str())
            .collect();
        return Err(StoreError::Invalid(format!(
            "dependency cycle through {}",
            stuck.join(", ")
        )));
    }
    Ok(order)
}

pub async fn create(pool: &PgPool, new: &NewWorkflow) -> Result<WorkflowView, StoreError> {
    let order = validate(&new.steps)?;
    let mut tx = pool.begin().await?;
    let graph: serde_json::Map<String, serde_json::Value> = new
        .steps
        .iter()
        .map(|s| (s.key.clone(), serde_json::json!(s.depends_on)))
        .collect();
    let wf = sqlx::query_as::<_, Workflow>(
        "insert into workflows (id, name, graph) values ($1, $2, $3) returning *",
    )
    .bind(Uuid::new_v4())
    .bind(&new.name)
    .bind(serde_json::Value::Object(graph))
    .fetch_one(&mut *tx)
    .await?;

    let trace = crate::telemetry::current_traceparent();
    let mut ids: HashMap<&str, Uuid> = HashMap::new();
    for i in order {
        let s = &new.steps[i];
        let id = Uuid::new_v4();
        let state = if s.depends_on.is_empty() {
            JobState::Queued
        } else {
            JobState::Blocked
        };
        sqlx::query(
            "insert into jobs (id, queue, kind, payload, max_attempts, state, workflow_id, step, trace_context)
             values ($1, $2, $3, coalesce($4, '{}'), $5, $6, $7, $8, $9)",
        )
        .bind(id)
        .bind(&s.queue)
        .bind(&s.kind)
        .bind(&s.payload)
        .bind(s.max_attempts.max(1))
        .bind(state)
        .bind(wf.id)
        .bind(&s.key)
        .bind(&trace)
        .execute(&mut *tx)
        .await?;
        for d in &s.depends_on {
            sqlx::query("insert into job_deps (job_id, depends_on) values ($1, $2)")
                .bind(id)
                .bind(ids[d.as_str()])
                .execute(&mut *tx)
                .await?;
        }
        ids.insert(&s.key, id);
    }
    tx.commit().await?;
    get(pool, wf.id).await
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct WorkflowSummary {
    pub id: Uuid,
    pub name: String,
    pub state: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub steps: i64,
    pub done: i64,
}

/// newest first, with how far along each one is
pub async fn list(pool: &PgPool, limit: i64) -> Result<Vec<WorkflowSummary>, StoreError> {
    Ok(sqlx::query_as::<_, WorkflowSummary>(
        "select w.id, w.name, w.state, w.created_at, w.finished_at,
                count(s.id) as steps,
                count(s.id) filter (where s.state in ('succeeded', 'dead', 'cancelled')) as done
         from workflows w
         left join (select id, workflow_id, state from jobs
                    union all
                    select id, workflow_id, state from jobs_history) s on s.workflow_id = w.id
         group by w.id
         order by w.created_at desc
         limit $1",
    )
    .bind(limit.clamp(1, 200))
    .fetch_all(pool)
    .await?)
}

pub async fn get(pool: &PgPool, id: Uuid) -> Result<WorkflowView, StoreError> {
    let workflow = sqlx::query_as::<_, Workflow>("select * from workflows where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or(StoreError::NotFound)?;
    let steps = sqlx::query_as::<_, Job>(
        "select * from (select * from jobs where workflow_id = $1
                        union all
                        select * from jobs_history where workflow_id = $1) s
         order by created_at, step",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;
    Ok(WorkflowView { workflow, steps })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(key: &str, deps: &[&str]) -> NewStep {
        NewStep {
            key: key.into(),
            kind: "noop".into(),
            queue: "default".into(),
            payload: None,
            max_attempts: 1,
            depends_on: deps.iter().map(|d| d.to_string()).collect(),
        }
    }

    #[test]
    fn diamond_orders_parents_first() {
        let steps = vec![
            step("d", &["b", "c"]),
            step("b", &["a"]),
            step("c", &["a"]),
            step("a", &[]),
        ];
        let order = validate(&steps).unwrap();
        let pos = |k: &str| order.iter().position(|&i| steps[i].key == k).unwrap();
        assert!(pos("a") < pos("b") && pos("a") < pos("c"));
        assert!(pos("b") < pos("d") && pos("c") < pos("d"));
    }

    #[test]
    fn catches_cycles_and_typos() {
        assert!(validate(&[step("a", &["b"]), step("b", &["a"])]).is_err());
        assert!(validate(&[step("a", &["a"])]).is_err());
        assert!(validate(&[step("a", &["nope"])]).is_err());
        assert!(validate(&[step("a", &[]), step("a", &[])]).is_err());
        assert!(validate(&[]).is_err());
    }
}
