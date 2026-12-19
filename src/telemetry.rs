//! logs, traces and metrics.
//!
//! traces go out over otlp when OTEL_EXPORTER_OTLP_ENDPOINT is set, otherwise
//! it's plain logs. the interesting bit is that a job's span is parented to the
//! request that enqueued it: we save the w3c traceparent on the job row and
//! pick it back up in the worker, so one trace shows the api call, the time the
//! job sat in the queue, and every attempt, even across processes and retries.
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::Context;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use std::collections::HashMap;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

pub struct Telemetry {
    provider: Option<SdkTracerProvider>,
    pub metrics: PrometheusHandle,
}

impl Telemetry {
    pub fn shutdown(self) {
        if let Some(p) = self.provider {
            // flush whatever spans are still buffered
            let _ = p.shutdown();
        }
    }
}

pub fn init(service: &str) -> anyhow::Result<Telemetry> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let fmt = tracing_subscriber::fmt::layer();

    let provider = if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok() {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .build()?;
        Some(
            SdkTracerProvider::builder()
                .with_batch_exporter(exporter)
                .with_resource(
                    Resource::builder()
                        .with_service_name(service.to_string())
                        .build(),
                )
                .build(),
        )
    } else {
        None
    };
    let otel = provider
        .as_ref()
        .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer("conveyor")));

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt)
        .with(otel)
        .init();

    // seconds. jobs range from a few ms to minutes, so the buckets do too
    let metrics = PrometheusBuilder::new()
        .set_buckets(&[
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
        ])?
        .install_recorder()?;

    Ok(Telemetry { provider, metrics })
}

/// traceparent for the current span, to store on a job we're enqueueing
pub fn current_traceparent() -> Option<String> {
    let cx = tracing::Span::current().context();
    let mut carrier = HashMap::new();
    TraceContextPropagator::new().inject_context(&cx, &mut carrier);
    carrier.remove("traceparent")
}

pub fn context_from(traceparent: Option<&str>) -> Option<Context> {
    let tp = traceparent?;
    let carrier = HashMap::from([("traceparent".to_string(), tp.to_string())]);
    Some(TraceContextPropagator::new().extract(&carrier))
}

/// make `span` a child of the trace the job was enqueued in
pub fn link_to_enqueuer(span: &tracing::Span, traceparent: Option<&str>) {
    if let Some(cx) = context_from(traceparent) {
        let _ = span.set_parent(cx);
    }
}
