//! toy handlers so the server does something out of the box. real users
//! build their own Registry; these are for demos, tests and load runs.
use crate::worker::{JobCtx, JobError, Registry};
use std::time::Duration;

fn num(ctx: &JobCtx, key: &str, default: u64) -> u64 {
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
            tokio::time::sleep(Duration::from_millis(num(&ctx, "ms", 100))).await;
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
        // a long job that checks in every 100ms and stops when asked to
        .register("countdown", |ctx| async move {
            for _ in 0..num(&ctx, "ticks", 100) {
                if ctx.should_stop() {
                    return Err("stopped".into());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok(())
        })
        // workflow helpers: emit puts a value on the job, sum adds up the
        // values its parents emitted
        .register("emit", |ctx| async move {
            let v = ctx.job.payload.get("value").cloned().unwrap_or(0.into());
            ctx.set_result(serde_json::json!({ "value": v }));
            Ok(())
        })
        .register("sum", |ctx| async move {
            let parents = ctx.parent_results().await?;
            let total: f64 = parents
                .values()
                .filter_map(|r| r.get("value")?.as_f64())
                .sum();
            ctx.set_result(serde_json::json!({ "value": total, "from": parents.len() }));
            Ok(())
        })
        .register("transfer", transfer_safe)
        .register("transfer_naive", transfer_naive)
}

/// moves money and completes the job in one transaction. if the worker dies
/// anywhere before the commit, none of it happened, and the retry applies it
/// exactly once.
async fn transfer_safe(ctx: JobCtx) -> Result<(), JobError> {
    let cents = num(&ctx, "cents", 100) as i64;
    let mut tx = ctx.transaction().await?;
    apply(tx.conn(), &ctx, "transfer", cents).await?;
    // the window a crash would land in
    tokio::time::sleep(Duration::from_millis(num(&ctx, "think_ms", 0))).await;
    tx.commit(Some(serde_json::json!({ "moved": cents }))).await
}

/// the same thing written the obvious way: effect first, completion later
/// by the worker. a crash in between applies it again on retry.
async fn transfer_naive(ctx: JobCtx) -> Result<(), JobError> {
    let cents = num(&ctx, "cents", 100) as i64;
    let mut conn = ctx.connection().await?;
    apply(&mut conn, &ctx, "transfer_naive", cents).await?;
    tokio::time::sleep(Duration::from_millis(num(&ctx, "think_ms", 0))).await;
    Ok(())
}

async fn apply(
    conn: &mut sqlx::PgConnection,
    ctx: &JobCtx,
    handler: &str,
    cents: i64,
) -> Result<(), JobError> {
    let to = ctx
        .job
        .payload
        .get("to")
        .and_then(|v| v.as_str())
        .unwrap_or("shop");
    let err = |e: sqlx::Error| JobError::from(e.to_string());
    sqlx::query("insert into demo_effects (job_id, handler, cents) values ($1, $2, $3)")
        .bind(ctx.job.id)
        .bind(handler)
        .bind(cents)
        .execute(&mut *conn)
        .await
        .map_err(err)?;
    sqlx::query(
        "insert into demo_accounts (name, cents) values ($1, $2)
         on conflict (name) do update set cents = demo_accounts.cents + excluded.cents",
    )
    .bind(to)
    .bind(cents)
    .execute(&mut *conn)
    .await
    .map_err(err)?;
    Ok(())
}
