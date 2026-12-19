//! toy handlers so the server does something out of the box. real users
//! build their own Registry; these are for demos, tests and load runs.
use crate::worker::{JobCtx, JobError, Registry};
use std::time::Duration;

fn ms(ctx: &JobCtx, key: &str, default: u64) -> u64 {
    ctx.job
        .payload
        .get(key)
        .and_then(|v| v.as_u64())
        .unwrap_or(default)
}

pub fn registry() -> Registry {
    Registry::new()
        .register("noop", |_| async { Ok(()) })
        .register("sleep", |ctx| async move {
            tokio::time::sleep(Duration::from_millis(ms(&ctx, "ms", 100))).await;
            Ok(())
        })
        .register("fail", |_| async { Err("failed on purpose".into()) })
        .register("flaky", |ctx| async move {
            let p = ctx
                .job
                .payload
                .get("fail_rate")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.5);
            if fastrand::f64() < p {
                Err("flaked".into())
            } else {
                Ok(())
            }
        })
        .register("bad_payload", |_| async {
            Err(JobError::permanent("payload makes no sense"))
        })
        .register("panic", |_| async { panic!("boom") })
}
