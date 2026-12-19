use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "job_state", rename_all = "lowercase")]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Dead,
    Cancelled,
    /// part of a workflow, waiting on the steps it depends on
    Blocked,
}

impl JobState {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Running => "running",
            JobState::Succeeded => "succeeded",
            JobState::Dead => "dead",
            JobState::Cancelled => "cancelled",
            JobState::Blocked => "blocked",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct Job {
    pub id: Uuid,
    pub queue: String,
    pub kind: String,
    pub payload: serde_json::Value,
    pub state: JobState,
    pub attempts: i32,
    pub max_attempts: i32,
    pub run_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub locked_by: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub lease_id: Option<Uuid>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub priority: i16,
    pub unique_key: Option<String>,
    pub workflow_id: Option<Uuid>,
    pub step: Option<String>,
    #[serde(skip)]
    pub trace_context: Option<String>,
    pub result: Option<serde_json::Value>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewJob {
    pub kind: String,
    #[serde(default = "default_queue")]
    pub queue: String,
    #[serde(default = "empty_object")]
    pub payload: serde_json::Value,
    #[serde(default = "default_attempts")]
    pub max_attempts: i32,
    pub run_at: Option<DateTime<Utc>>,
    /// higher runs first within a queue
    #[serde(default)]
    pub priority: i16,
    /// while a job with this key is queued or running, enqueueing another one
    /// returns the existing job instead of making a duplicate
    pub unique_key: Option<String>,
}

fn default_queue() -> String {
    "default".into()
}

fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_attempts() -> i32 {
    5
}

impl NewJob {
    pub fn new(kind: impl Into<String>, payload: serde_json::Value) -> Self {
        Self {
            kind: kind.into(),
            queue: default_queue(),
            payload,
            max_attempts: default_attempts(),
            run_at: None,
            priority: 0,
            unique_key: None,
        }
    }
}
