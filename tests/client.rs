//! the http client against a real router on a random port
use conveyor::client::{Client, ClientError};
use conveyor::job::{JobState, NewJob};
use serde_json::json;
use sqlx::PgPool;

async fn serve(pool: PgPool) -> Client {
    let metrics = metrics_exporter_prometheus::PrometheusBuilder::new()
        .build_recorder()
        .handle();
    let app = conveyor::api::router(pool, metrics);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Client::new(format!("http://{addr}"))
}

#[sqlx::test]
async fn round_trip_through_the_api(pool: PgPool) {
    let c = serve(pool).await;
    let mut j = NewJob::new("send_email", json!({"to": "a@example.com"}));
    j.unique_key = Some("welcome-1".into());
    let made = c.enqueue(&j).await.unwrap();
    assert_eq!(
        c.enqueue(&j).await.unwrap().id,
        made.id,
        "unique key dedupes over http too"
    );
    assert_eq!(c.get(made.id).await.unwrap().payload["to"], "a@example.com");

    assert_eq!(
        c.enqueue_batch(&[NewJob::new("a", json!({})), NewJob::new("b", json!({}))])
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        c.list(Some(JobState::Queued), None, 10)
            .await
            .unwrap()
            .len(),
        3
    );

    assert_eq!(c.cancel(made.id).await.unwrap().state, JobState::Cancelled);
    match c.retry(made.id).await {
        Err(ClientError::Api { status, message }) => {
            assert_eq!(status, 409);
            assert!(message.contains("cancelled"));
        }
        other => panic!("expected a 409, got {other:?}"),
    }
}
