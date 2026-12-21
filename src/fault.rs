//! fault injection, for testing what sits around conveyor rather than
//! conveyor itself: a canary rollout should notice a release that fails
//! requests and roll it back, and the only honest way to prove that is to
//! ship one. off unless CONVEYOR_FAULT_RATE is set.

use axum::{
    extract::Request,
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};

/// share of api requests (0 to 1) answered with a 500. health and metrics
/// are never touched, so the pod looks fine to kubernetes: the failure only
/// shows up where users see it
pub fn rate() -> f64 {
    std::env::var("CONVEYOR_FAULT_RATE")
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|r| *r > 0.0)
        .map(|r| r.min(1.0))
        .unwrap_or(0.0)
}

pub fn exempt(path: &str) -> bool {
    path == "/health" || path == "/metrics"
}

pub async fn inject(rate: f64, req: Request, next: Next) -> Response {
    if !exempt(req.uri().path()) && fastrand::f64() < rate {
        metrics::counter!("conveyor_injected_faults_total").increment(1);
        return (StatusCode::INTERNAL_SERVER_ERROR, "injected fault").into_response();
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_and_metrics_are_never_faulted() {
        assert!(exempt("/health"));
        assert!(exempt("/metrics"));
        assert!(!exempt("/jobs"));
    }

    #[test]
    fn rate_reads_the_env_and_clamps() {
        std::env::set_var("CONVEYOR_FAULT_RATE", "3");
        assert_eq!(rate(), 1.0);
        std::env::set_var("CONVEYOR_FAULT_RATE", "nope");
        assert_eq!(rate(), 0.0);
        std::env::remove_var("CONVEYOR_FAULT_RATE");
        assert_eq!(rate(), 0.0);
    }
}
