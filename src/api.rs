use crate::job::{Job, JobState, NewJob};
use crate::limits::{self, Limit, LimitSpec};
use crate::schedule::{self, Schedule, ScheduleSpec};
use crate::store::{self, StoreError};
use crate::workflow::{self, NewWorkflow, WorkflowView};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use metrics_exporter_prometheus::PrometheusHandle;
use serde::Deserialize;
use serde_json::json;
use sqlx::PgPool;
use tower_http::trace::{DefaultMakeSpan, TraceLayer};
use tracing::Level;
use uuid::Uuid;

pub fn router(pool: PgPool, metrics: PrometheusHandle) -> Router {
    let metrics_route = Router::new().route(
        "/metrics",
        get(move || std::future::ready(metrics.render())),
    );
    let fault_rate = crate::fault::rate();
    if fault_rate > 0.0 {
        tracing::warn!(rate = fault_rate, "fault injection is on");
    }
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        // a small dashboard, one static page that polls this same api
        .route(
            "/ui",
            get(|| async { axum::response::Html(include_str!("ui.html")) }),
        )
        .route("/jobs", post(enqueue).get(list))
        .route("/jobs/batch", post(enqueue_batch))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/cancel", post(cancel))
        .route("/jobs/{id}/retry", post(retry))
        .route("/queues", get(queues))
        .route("/workflows", post(create_workflow).get(list_workflows))
        .route("/workflows/{id}", get(get_workflow))
        .route("/limits", get(list_limits))
        .route("/limits/{kind}", put(put_limit).delete(delete_limit))
        .route("/schedules", get(list_schedules))
        .route(
            "/schedules/{name}",
            put(put_schedule).delete(delete_schedule),
        )
        .with_state(pool)
        .merge(metrics_route)
        // info level so request spans survive the default filter; they're the
        // parents of every job span, so losing them loses the whole trace
        .layer(
            TraceLayer::new_for_http().make_span_with(DefaultMakeSpan::new().level(Level::INFO)),
        );
    if fault_rate > 0.0 {
        app.layer(axum::middleware::from_fn(move |req, next| {
            crate::fault::inject(fault_rate, req, next)
        }))
    } else {
        app
    }
}

impl IntoResponse for StoreError {
    fn into_response(self) -> Response {
        let status = match &self {
            StoreError::NotFound => StatusCode::NOT_FOUND,
            StoreError::Invalid(_) => StatusCode::BAD_REQUEST,
            StoreError::WrongState(_) => StatusCode::CONFLICT,
            StoreError::Db(e) => {
                tracing::error!(error = %e, "db error");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        let msg = match status {
            StatusCode::INTERNAL_SERVER_ERROR => "internal error".to_string(),
            _ => self.to_string(),
        };
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

async fn enqueue(
    State(pool): State<PgPool>,
    Json(new): Json<NewJob>,
) -> Result<(StatusCode, Json<Job>), StoreError> {
    // 201 for a new job, 200 when the unique key matched one already in flight
    Ok(match store::enqueue(&pool, &new).await? {
        store::Enqueued::Created(job) => (StatusCode::CREATED, Json(job)),
        store::Enqueued::Existing(job) => (StatusCode::OK, Json(job)),
    })
}

async fn get_job(
    State(pool): State<PgPool>,
    Path(id): Path<Uuid>,
) -> Result<Json<Job>, StoreError> {
    Ok(Json(store::get(&pool, id).await?))
}

#[derive(Deserialize)]
struct ListParams {
    state: Option<JobState>,
    queue: Option<String>,
    limit: Option<i64>,
}

async fn list(
    State(pool): State<PgPool>,
    Query(p): Query<ListParams>,
) -> Result<Json<Vec<Job>>, StoreError> {
    let jobs = store::list(&pool, p.state, p.queue.as_deref(), p.limit.unwrap_or(50)).await?;
    Ok(Json(jobs))
}

/// 200 when the job was cancelled on the spot, 202 when it's running and the
/// worker has been asked to stop it
async fn cancel(
    State(pool): State<PgPool>,
    Path(id): Path<Uuid>,
) -> Result<(StatusCode, Json<Job>), StoreError> {
    let job = store::cancel(&pool, id).await?;
    let code = if job.state == JobState::Running {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((code, Json(job)))
}

async fn retry(State(pool): State<PgPool>, Path(id): Path<Uuid>) -> Result<Json<Job>, StoreError> {
    Ok(Json(store::retry(&pool, id).await?))
}

async fn queues(State(pool): State<PgPool>) -> Result<Json<Vec<store::QueueStats>>, StoreError> {
    Ok(Json(store::stats(&pool).await?))
}

async fn list_schedules(State(pool): State<PgPool>) -> Result<Json<Vec<Schedule>>, StoreError> {
    Ok(Json(schedule::list(&pool).await?))
}

async fn put_schedule(
    State(pool): State<PgPool>,
    Path(name): Path<String>,
    Json(spec): Json<ScheduleSpec>,
) -> Result<Json<Schedule>, StoreError> {
    Ok(Json(schedule::upsert(&pool, &name, &spec).await?))
}

async fn delete_schedule(
    State(pool): State<PgPool>,
    Path(name): Path<String>,
) -> Result<StatusCode, StoreError> {
    schedule::delete(&pool, &name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn create_workflow(
    State(pool): State<PgPool>,
    Json(new): Json<NewWorkflow>,
) -> Result<(StatusCode, Json<WorkflowView>), StoreError> {
    Ok((
        StatusCode::CREATED,
        Json(workflow::create(&pool, &new).await?),
    ))
}

async fn get_workflow(
    State(pool): State<PgPool>,
    Path(id): Path<Uuid>,
) -> Result<Json<WorkflowView>, StoreError> {
    Ok(Json(workflow::get(&pool, id).await?))
}

async fn enqueue_batch(
    State(pool): State<PgPool>,
    Json(jobs): Json<Vec<NewJob>>,
) -> Result<(StatusCode, Json<serde_json::Value>), StoreError> {
    let n = store::enqueue_batch(&pool, &jobs).await?;
    Ok((StatusCode::CREATED, Json(json!({ "enqueued": n }))))
}

async fn list_limits(State(pool): State<PgPool>) -> Result<Json<Vec<Limit>>, StoreError> {
    Ok(Json(limits::list(&pool).await?))
}

async fn put_limit(
    State(pool): State<PgPool>,
    Path(kind): Path<String>,
    Json(spec): Json<LimitSpec>,
) -> Result<Json<Limit>, StoreError> {
    Ok(Json(limits::set(&pool, &kind, &spec).await?))
}

async fn delete_limit(
    State(pool): State<PgPool>,
    Path(kind): Path<String>,
) -> Result<StatusCode, StoreError> {
    limits::delete(&pool, &kind).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_workflows(
    State(pool): State<PgPool>,
    Query(p): Query<ListParams>,
) -> Result<Json<Vec<workflow::WorkflowSummary>>, StoreError> {
    Ok(Json(workflow::list(&pool, p.limit.unwrap_or(30)).await?))
}
