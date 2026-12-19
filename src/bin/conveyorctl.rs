//! conveyorctl: poke a running conveyor from the terminal.
//!
//!   conveyorctl enqueue sleep --payload '{"ms":500}'
//!   conveyorctl jobs --state dead
//!   conveyorctl retry <id>
//!   conveyorctl queues
use clap::{Parser, Subcommand};
use conveyor::client::Client;
use conveyor::job::{JobState, NewJob};
use reqwest::Method;
use serde_json::{json, Value};
use uuid::Uuid;

#[derive(Parser)]
#[command(name = "conveyorctl", about = "talk to a conveyor server")]
struct Cli {
    #[arg(long, env = "CONVEYOR_URL", default_value = "http://localhost:8080")]
    url: String,
    /// print raw json instead of tables
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// add a job
    Enqueue {
        kind: String,
        #[arg(long, default_value = "{}")]
        payload: String,
        #[arg(long, default_value = "default")]
        queue: String,
        #[arg(long, default_value_t = 0)]
        priority: i16,
        #[arg(long, default_value_t = 5)]
        attempts: i32,
        #[arg(long)]
        unique: Option<String>,
        /// run it this many seconds from now
        #[arg(long)]
        delay: Option<i64>,
    },
    /// list jobs
    Jobs {
        #[arg(long)]
        state: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: i64,
    },
    /// show one job
    Get {
        id: Uuid,
    },
    Cancel {
        id: Uuid,
    },
    /// send a dead job round again
    Retry {
        id: Uuid,
    },
    /// retry every dead job (optionally of one kind)
    RetryDead {
        #[arg(long)]
        kind: Option<String>,
    },
    /// counts per queue
    Queues,
    /// show a workflow and its steps
    Workflow {
        id: Uuid,
    },
    /// create a workflow from a json file
    Run {
        file: std::path::PathBuf,
    },
    /// set a rate limit: conveyorctl limit emails 10 --burst 20
    Limit {
        kind: String,
        per_second: f64,
        #[arg(long)]
        burst: Option<f64>,
    },
    /// add or replace a cron schedule
    Schedule {
        name: String,
        cron: String,
        kind: String,
        #[arg(long, default_value = "{}")]
        payload: String,
    },
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let c = Client::new(&cli.url);
    if let Err(e) = run(&c, cli.cmd, cli.json).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn parse_state(s: &str) -> anyhow::Result<JobState> {
    serde_json::from_value(Value::String(s.to_string()))
        .map_err(|_| anyhow::anyhow!("unknown state '{s}'"))
}

fn short(id: &Uuid) -> String {
    id.to_string()[..8].to_string()
}

async fn run(c: &Client, cmd: Cmd, raw: bool) -> anyhow::Result<()> {
    match cmd {
        Cmd::Enqueue {
            kind,
            payload,
            queue,
            priority,
            attempts,
            unique,
            delay,
        } => {
            let mut j = NewJob::new(kind, serde_json::from_str(&payload)?);
            j.queue = queue;
            j.priority = priority;
            j.max_attempts = attempts;
            j.unique_key = unique;
            j.run_at = delay.map(|s| chrono::Utc::now() + chrono::Duration::seconds(s));
            let job = c.enqueue(&j).await?;
            println!("{}", job.id);
        }
        Cmd::Jobs {
            state,
            queue,
            limit,
        } => {
            let state = state.as_deref().map(parse_state).transpose()?;
            let jobs = c.list(state, queue.as_deref(), limit).await?;
            if raw {
                println!("{}", serde_json::to_string_pretty(&jobs)?);
                return Ok(());
            }
            println!("id         queue      kind             state      attempts  last error");
            for j in jobs {
                println!(
                    "{:<10} {:<10} {:<16} {:<10} {:>4}/{:<3}  {}",
                    short(&j.id),
                    j.queue,
                    j.kind,
                    j.state.as_str(),
                    j.attempts,
                    j.max_attempts,
                    j.last_error.unwrap_or_default()
                );
            }
        }
        Cmd::Get { id } => println!("{}", serde_json::to_string_pretty(&c.get(id).await?)?),
        Cmd::Cancel { id } => {
            let j = c.cancel(id).await?;
            let what = if j.state == JobState::Running {
                "cancel requested"
            } else {
                "cancelled"
            };
            println!("{} {what}", short(&j.id));
        }
        Cmd::Retry { id } => println!("{} queued again", short(&c.retry(id).await?.id)),
        Cmd::RetryDead { kind } => {
            let mut n = 0;
            for j in c.list(Some(JobState::Dead), None, 500).await? {
                if kind.as_deref().is_none_or(|k| k == j.kind) {
                    c.retry(j.id).await?;
                    n += 1;
                }
            }
            println!("retried {n} dead jobs");
        }
        Cmd::Queues => {
            let v = c.raw_get("/queues").await?;
            if raw {
                println!("{}", serde_json::to_string_pretty(&v)?);
                return Ok(());
            }
            println!("queue          queued  running  blocked  succeeded   dead  cancelled");
            for q in v.as_array().into_iter().flatten() {
                let n = |k: &str| q[k].as_i64().unwrap_or(0);
                println!(
                    "{:<12} {:>8} {:>8} {:>8} {:>10} {:>6} {:>10}",
                    q["queue"].as_str().unwrap_or("?"),
                    n("queued"),
                    n("running"),
                    n("blocked"),
                    n("succeeded"),
                    n("dead"),
                    n("cancelled")
                );
            }
        }
        Cmd::Workflow { id } => {
            let w = c.raw_get(&format!("/workflows/{id}")).await?;
            if raw {
                println!("{}", serde_json::to_string_pretty(&w)?);
                return Ok(());
            }
            println!(
                "{} {} ({})",
                w["name"].as_str().unwrap_or(""),
                w["state"].as_str().unwrap_or(""),
                id
            );
            for s in w["steps"].as_array().into_iter().flatten() {
                println!(
                    "  {:<14} {:<10} attempts {}",
                    s["step"].as_str().unwrap_or(""),
                    s["state"].as_str().unwrap_or(""),
                    s["attempts"]
                );
            }
        }
        Cmd::Run { file } => {
            let body: Value = serde_json::from_str(&std::fs::read_to_string(file)?)?;
            let w = c.raw_send(Method::POST, "/workflows", Some(body)).await?;
            println!("{}", w["id"].as_str().unwrap_or(""));
        }
        Cmd::Limit {
            kind,
            per_second,
            burst,
        } => {
            c.raw_send(
                Method::PUT,
                &format!("/limits/{kind}"),
                Some(json!({"per_second": per_second, "burst": burst})),
            )
            .await?;
            println!("{kind}: {per_second}/s");
        }
        Cmd::Schedule {
            name,
            cron,
            kind,
            payload,
        } => {
            let p: Value = serde_json::from_str(&payload)?;
            let s = c
                .raw_send(
                    Method::PUT,
                    &format!("/schedules/{name}"),
                    Some(json!({"cron": cron, "kind": kind, "payload": p})),
                )
                .await?;
            println!(
                "{name} next at {}",
                s["next_run_at"].as_str().unwrap_or("?")
            );
        }
    }
    Ok(())
}
