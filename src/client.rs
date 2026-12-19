//! a small typed client for the http api, used by conveyorctl and handy from
//! any rust service that wants to enqueue work without touching postgres.
use crate::job::{Job, JobState, NewJob};
use serde::de::DeserializeOwned;
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("{status}: {message}")]
    Api { status: u16, message: String },
    #[error(transparent)]
    Http(#[from] reqwest::Error),
}

#[derive(Clone)]
pub struct Client {
    base: String,
    http: reqwest::Client,
}

impl Client {
    pub fn new(base: impl Into<String>) -> Self {
        Self {
            base: base.into().trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    async fn read<T: DeserializeOwned>(resp: reqwest::Response) -> Result<T, ClientError> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp.json().await?);
        }
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        let message = body
            .get("error")
            .and_then(|m| m.as_str())
            .unwrap_or("request failed")
            .to_string();
        Err(ClientError::Api {
            status: status.as_u16(),
            message,
        })
    }

    pub async fn enqueue(&self, job: &NewJob) -> Result<Job, ClientError> {
        Self::read(
            self.http
                .post(self.url("/jobs"))
                .json(&job_body(job))
                .send()
                .await?,
        )
        .await
    }

    pub async fn enqueue_batch(&self, jobs: &[NewJob]) -> Result<u64, ClientError> {
        let body: Vec<Value> = jobs.iter().map(job_body).collect();
        let v: Value = Self::read(
            self.http
                .post(self.url("/jobs/batch"))
                .json(&body)
                .send()
                .await?,
        )
        .await?;
        Ok(v["enqueued"].as_u64().unwrap_or(0))
    }

    pub async fn get(&self, id: Uuid) -> Result<Job, ClientError> {
        Self::read(
            self.http
                .get(self.url(&format!("/jobs/{id}")))
                .send()
                .await?,
        )
        .await
    }

    pub async fn list(
        &self,
        state: Option<JobState>,
        queue: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Job>, ClientError> {
        let mut q: Vec<(&str, String)> = vec![("limit", limit.to_string())];
        if let Some(s) = state {
            q.push(("state", s.as_str().to_string()));
        }
        if let Some(qn) = queue {
            q.push(("queue", qn.to_string()));
        }
        Self::read(self.http.get(self.url("/jobs")).query(&q).send().await?).await
    }

    pub async fn cancel(&self, id: Uuid) -> Result<Job, ClientError> {
        Self::read(
            self.http
                .post(self.url(&format!("/jobs/{id}/cancel")))
                .send()
                .await?,
        )
        .await
    }

    pub async fn retry(&self, id: Uuid) -> Result<Job, ClientError> {
        Self::read(
            self.http
                .post(self.url(&format!("/jobs/{id}/retry")))
                .send()
                .await?,
        )
        .await
    }

    pub async fn raw_get(&self, path: &str) -> Result<Value, ClientError> {
        Self::read(self.http.get(self.url(path)).send().await?).await
    }

    pub async fn raw_send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, ClientError> {
        let mut req = self.http.request(method, self.url(path));
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await?;
        if resp.status() == reqwest::StatusCode::NO_CONTENT {
            return Ok(Value::Null);
        }
        Self::read(resp).await
    }
}

fn job_body(j: &NewJob) -> Value {
    serde_json::json!({
        "kind": j.kind, "queue": j.queue, "payload": j.payload, "max_attempts": j.max_attempts,
        "run_at": j.run_at, "priority": j.priority, "unique_key": j.unique_key,
    })
}
