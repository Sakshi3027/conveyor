# conveyor

[![ci](https://github.com/Sakshi3027/conveyor/actions/workflows/ci.yml/badge.svg)](https://github.com/Sakshi3027/conveyor/actions/workflows/ci.yml)

**A durable job queue and workflow engine in Rust, built on nothing but Postgres.** Services hand it work ("send this email", "build this report", "run these five steps in order"), and conveyor makes sure every job runs to completion even when workers crash halfway, Postgres restarts, or two workers reach for the same job at the same instant. It does retries with backoff, dead-letter jobs, priorities, delayed and cron jobs, dedupe keys, rate limits shared across every worker, cancelling jobs mid-run, and workflows where steps wait on other steps and pass their results along. It comes with a CLI, a typed Rust client and a small web UI.

It starts from the question every background job system has to answer: *the worker that took this job just died, so who finishes it, and how do we stop the dead one from finishing it too if it wakes back up?* Answering that properly takes `FOR UPDATE SKIP LOCKED` claims, leases with heartbeats, a fencing token on every write, and a reaper. Then the tests try to break it: eight workers racing for the same rows, stale workers reporting late, two workflow parents finishing in the same millisecond, property tests that throw random operation sequences at the store, and `kill -9` on workers plus a Postgres restart in the middle of a load run.

![Grafana during mixed traffic. One worker gets kill -9'd around 23:54 and the reaped panel shows its jobs being picked back up](docs/images/grafana.png)

| | |
|---|---|
| ![Chaos run output](docs/images/chaos.png) | ![One workflow as a single trace](docs/images/trace.png) |
| Ten thousand jobs while workers are killed with `kill -9` every couple of seconds and Postgres restarts halfway. Every job finished, none went missing, none finished twice. | One workflow as one trace: the request that created it, both branches, three failed attempts of a flaky step with backoff between them, then the final step. Job spans join the enqueuer's trace through a `traceparent` saved on the job row. |
| ![Web UI](docs/images/ui.png) | ![conveyorctl](docs/images/cli.png) |
| The built in UI at `/ui`: queues, workflows drawn as graphs with each step's state, and dead jobs with a retry button. | `conveyorctl` for the terminal: enqueue, list, retry every dead job of a kind, set rate limits and cron schedules. |

## What it guarantees

| Situation | What happens |
|---|---|
| Eight workers poll at the same moment | Each job goes to exactly one of them. `SKIP LOCKED` means they walk past each other's rows instead of waiting on them. |
| A worker is killed mid job | Its lease stops being renewed. A reaper puts the job back in line, and another worker finishes it. |
| The "dead" worker was only frozen and wakes up later | Its writes carry the lease id it was given. The job has a new lease now, so its late result is ignored. |
| A handler panics | The panic stays inside that job's task. The job is retried, and the worker keeps going. |
| A job keeps failing | Retries with exponential backoff and jitter, then goes to `dead` with its last error. One API call sends it round again. |
| A handler knows retrying is pointless | It returns a permanent error, and the job goes straight to `dead`. |
| The same report gets enqueued twice while one is still pending | With a `unique_key` you get the existing job back (HTTP 200 instead of 201). Once it's done the key is free again. |
| Two steps of a workflow finish at the same instant | The step that needs both still starts. A row lock in the trigger makes them take turns. Without it, each sees the other as unfinished and the child waits forever. A test proves this. |
| A workflow step dies | Everything downstream is cancelled. Unrelated branches carry on. Retrying the dead step brings the cancelled ones back. |
| Every worker runs the cron ticker | Each schedule fires once per slot. Due rows are claimed with `SKIP LOCKED`, and the job's unique key includes the slot time. |
| A deploy sends SIGTERM | The worker stops claiming and gives running jobs time to finish. Anything left is handed straight back instead of waiting for the lease to expire. |
| Someone cancels a job that's already running | The worker hears about it over `LISTEN` within milliseconds and fires the handler's cancel token. A handler that ignores it is aborted after a grace period. Either way the job ends `cancelled` and is never retried. |
| A handler writes to the database and the worker dies before the job is marked done | If the handler used `ctx.transaction()`, its writes and the completion commit together, so the retry applies them exactly once. A test runs the same crash against a handler written the obvious way and shows its effect landing twice. |
| "At most 10 emails a second", with twenty workers running | One token bucket per kind, stored as a row and refilled in the same `update` that takes a token. Exact across any number of workers. A throttled job goes back in line for when the next token is due and keeps its attempts. |
| A workflow step needs what an earlier step produced | Handlers call `ctx.set_result(...)`. Children read their parents' results with `ctx.parent_results()`. |
| Months of finished jobs pile up | Old finished jobs move to `jobs_history`, partitioned by month. Retention drops whole partitions, so there's no giant delete and no vacuum debt. Archived jobs still come back from `GET /jobs/{id}`. |

## Results

**Chaos.** Ten thousand jobs with workers killed by `kill -9` every two seconds and one Postgres restart: every job succeeded, none missing, none dead. A few hundred ran more than once because their worker died under them, which is the honest at-least-once part of the deal: delivery is at least once, completion is recorded exactly once.

**Throughput.** The first benchmark was slower than it should have been, and the cause turned out to be one line. Workers claimed with `queue = any($1)`. With an array, Postgres can't read the index in priority order, so every claim fetched every queued row and sorted them to return four. A claim cost as much as the whole backlog. Switching to one queue per claim lets the index stop after `limit` rows:

```
backlog of ~28k jobs, claiming 4
queue = any('{default}')   bitmap scan over 27,854 rows    13.6 ms
queue = 'default'          index scan, 4 rows               0.09 ms
```

![Throughput before and after the claim fix](docs/images/throughput.png)

All of this runs on a 2 core machine with Postgres, workers and the load generator sharing it, so treat the numbers as relative. Full plans are in [`load/results/claim-plan.txt`](load/results/claim-plan.txt).

**Batched completions.** With the claim fixed, the per-job `update` that marks a job done became the busiest round trip. Jobs that finish together now share one `update ... from unnest(...)`. One worker process draining 50k no-op jobs with 64 slots went from 3,449 to 5,971 jobs a second ([`load/results/completions.csv`](load/results/completions.csv)). Workflow steps still complete one at a time, because the workflow trigger locks each workflow row, and one statement touching several workflows in no fixed order could deadlock with another.

**Pickup latency.** On an idle system a new job starts in about 1 ms at the median and 3 ms at p99. Workers `LISTEN` for a notification from a trigger instead of polling, and fall back to polling only if a notification is missed.

## Architecture

![Architecture](docs/images/architecture.png)

Everything lives in Postgres: jobs, workflow edges and cron schedules. There's no broker, so a job and your own data can be written in the same transaction (`store::enqueue_on` takes your connection). The job then exists if and only if your write committed.

**Life of a job**

```
             enqueue                claim (skip locked, new lease id)
  (blocked) ────────▶  queued  ─────────────────────────────▶  running
      ▲                  ▲  ▲                                   │  │  │
      │ parents done     │  └── fail + backoff (attempts left) ─┘  │  │
      │                  └───── lease expired: reaper ─────────────┘  │
                                                                      ├──▶ succeeded
                                     fail, no attempts left ──────────┼──▶ dead ──retry──▶ queued
                                     upstream step died ──────────────┴──▶ cancelled
```

**Claiming.** `update ... where id in (select ... for update skip locked limit n) returning *` claims and leases in one statement. A busy worker waits a few milliseconds to claim several free slots in one round trip. An idle worker claims straight away.

**Leases and fencing.** Every claim gets a fresh `lease_id` and an expiry. A heartbeat pushes the expiry out every third of the lease. `complete`, `fail` and `heartbeat` all say `where lease_id = $mine`, so a worker that lost its lease can't change anything. If a heartbeat finds the lease gone, the handler's `lease_lost` token fires so long jobs can stop early.

**Cancelling.** A queued job is cancelled on the spot. A running one gets `cancel_requested_at` plus a `pg_notify`, and the worker running it fires the handler's token. Heartbeats pick up a missed notification. If the worker dies first, the reaper sees the request and marks the job cancelled instead of retrying it.

**Exactly-once effects.** Execution is at least once, so "exactly once" has to come from the handler's side. `ctx.transaction()` gives the handler a transaction whose last statement marks the job succeeded, checked against its lease. If the worker died or lost the lease, either nothing commits or the completion matches no row and the whole transaction rolls back.

**Rate limits.** A row per kind holds `tokens` and `updated_at`. Taking a token refills the bucket for the elapsed time and takes one, all in a single locked `update`. Workers cache which kinds are limited, so unlimited kinds never pay for the lookup.

**Retention.** An archiver moves finished jobs older than a day into `jobs_history` (monthly range partitions on `finished_at`) and drops partitions past the retention window. Workflow steps only move once their whole workflow is finished. Every process runs the loop, and an advisory lock lets one of them do the work.

**Workflows.** Steps with no dependencies start `queued`, the rest `blocked`. A trigger on `jobs` does the rest inside the same transaction as each state change: it unblocks children whose parents all succeeded, cancels the subtree under a dead step, restores it when that step is retried, and marks the workflow `succeeded` or `failed` at the end. Because it's a trigger, every path that finishes a job (worker, reaper, API) moves workflows forward with no extra code.

## Key design decisions

| Decision | Why |
|---|---|
| Postgres instead of Redis or Kafka | Transactional enqueue with your own data, one less system to run, and `SKIP LOCKED` makes it a solid queue well into thousands of jobs per second. |
| Leases plus a fencing token, not just a lock | A row lock dies with the connection, but a frozen process can come back. The lease id is what makes late writes harmless. |
| At-least-once execution, exactly-once completion | Exactly-once execution isn't possible when workers can die after doing the work but before saying so. Handlers should be idempotent, and the queue guarantees the result is recorded once. |
| One worker per queue | Keeps the claim query on its fast path, and a flood on one queue can't starve another. |
| Workflow logic in a trigger | It runs in the same transaction as the state change, from every code path. The row lock on the workflow fixes the two-parents race. |
| Backoff with equal jitter | Half the delay fixed, half random, so a burst of failures doesn't come back as a burst of retries. |
| Release on shutdown | Waiting out a 30 second lease on every deploy would be slow for no reason. |
| Token buckets in Postgres | Rate limits have to hold across every worker. A bucket row with its own refill math is exact without another system to run. |
| History in partitions, not one big table | Retention becomes `drop table` on an old month instead of deleting millions of rows. |
| Batch completions, but not for workflow steps | The speedup is worth it for plain jobs. For workflow steps, row locks taken in no fixed order would make deadlocks possible. |

## Tech stack

Rust · Tokio · Axum · sqlx · PostgreSQL 16 (`SKIP LOCKED`, `LISTEN/NOTIFY`, plpgsql triggers) · OpenTelemetry (OTLP) · Jaeger · Prometheus · Grafana · Docker Compose · GitHub Actions

## Repository map

```
src/
  main.rs        process wiring: api, one worker per queue, scheduler, signals
  api.rs         http routes
  store.rs       every job query: enqueue, claim, complete, fail, heartbeat, reap, release
  worker.rs      claim loop, handler registry, heartbeats, reaper, LISTEN, drain
  workflow.rs    dag validation and creation
  schedule.rs    cron schedules and the ticker
  backoff.rs     exponential backoff with jitter
  telemetry.rs   tracing, otlp export, traceparent on jobs, prometheus
  limits.rs      token bucket rate limits per kind
  completer.rs   batches completions into one update
  retention.rs   archive to partitioned history, drop old partitions
  client.rs      typed http client
  bin/conveyorctl.rs   the cli
  ui.html        the web ui, served at /ui
  demo.rs        toy handlers: noop, sleep, flaky, fail, panic, countdown, emit/sum, safe and naive transfers
migrations/      schema, leases, priorities, workflows and their trigger, notify, results, rate limits, history
tests/           queue, worker, workflow, handler, limits, retention, client and property tests
load/            chaos.sh, bench.sh, bench-completions.sh, traffic.py, plot.py, results/
deploy/          prometheus, alert rules, grafana dashboard, jaeger config
```

## Run it locally

```bash
docker compose up -d --build --scale worker=3
# grafana http://localhost:3000   jaeger http://localhost:16686   prometheus http://localhost:9090

# a job
curl -s -XPOST localhost:8080/jobs -H 'content-type: application/json' \
  -d '{"kind":"sleep","payload":{"ms":200}}'

# one that fails a few times before it works
curl -s -XPOST localhost:8080/jobs -H 'content-type: application/json' \
  -d '{"kind":"flaky","payload":{"fail_rate":0.6},"max_attempts":5}'

# a workflow: orders and refunds wait for extract, publish waits for both
curl -s -XPOST localhost:8080/workflows -H 'content-type: application/json' -d '{
  "name": "nightly-report",
  "steps": [
    {"key": "extract", "kind": "sleep", "payload": {"ms": 200}},
    {"key": "orders",  "kind": "sleep", "depends_on": ["extract"]},
    {"key": "refunds", "kind": "flaky", "depends_on": ["extract"]},
    {"key": "publish", "kind": "noop",  "depends_on": ["orders", "refunds"]}
  ]}'

# every 15 minutes
curl -s -XPUT localhost:8080/schedules/cleanup -H 'content-type: application/json' \
  -d '{"cron":"*/15 * * * *","kind":"noop"}'

curl -s localhost:8080/queues
open http://localhost:8080/ui
```

Or from the terminal (`cargo install --path .` puts `conveyorctl` on your path, and it's in the image too):

```bash
conveyorctl enqueue sleep --payload '{"ms":300}'
conveyorctl queues
conveyorctl jobs --state dead
conveyorctl retry-dead --kind send_email
conveyorctl cancel <id>
conveyorctl limit send_email 10 --burst 20
conveyorctl schedule nightly "0 3 * * *" cleanup
```

Writing your own handlers:

```rust
let registry = Registry::new()
    .register("send_email", |ctx| async move {
        let to = ctx.job.payload["to"].as_str().ok_or(JobError::permanent("no address"))?;
        mailer::send(to).await.map_err(|e| e.to_string())?; // plain errors get retried
        Ok(())
    })
    // long job that stops when cancelled or when it loses its lease
    .register("reindex", |ctx| async move {
        for batch in batches() {
            if ctx.should_stop() { return Err("stopped".into()); }
            batch.run().await?;
        }
        Ok(())
    })
    // a database effect that happens exactly once, crash or not
    .register("credit", |ctx| async move {
        let mut tx = ctx.transaction().await?;
        sqlx::query("update accounts set cents = cents + $1 where id = $2")
            .bind(500).bind(account(&ctx)).execute(tx.conn()).await.map_err(|e| e.to_string())?;
        tx.commit(Some(json!({"credited": 500}))).await // marks the job done in the same commit
    });
Worker::new(pool, registry, WorkerConfig { queue: "emails".into(), concurrency: 4, ..Default::default() })
    .run(shutdown, Duration::from_secs(20))
    .await;
```

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | local compose postgres | |
| `CONVEYOR_QUEUES` | `default:8` | `name:concurrency,...`. Empty means api only |
| `CONVEYOR_LEASE_MS` | `30000` | how long a claim lasts without a heartbeat |
| `CONVEYOR_DRAIN_MS` | `20000` | how long shutdown waits for running jobs |
| `CONVEYOR_BATCH_COMPLETE` | `1` | share one update between jobs finishing together |
| `CONVEYOR_ARCHIVE_AFTER_SECS` | `86400` | finished jobs move to history after this |
| `CONVEYOR_HISTORY_DAYS` | `30` | history partitions are dropped after this |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | set it to export traces |

## API

| Method | Path | |
|---|---|---|
| POST | `/jobs` | enqueue one job. 201 new, 200 if its `unique_key` matched a live job |
| POST | `/jobs/batch` | up to 10,000 jobs in one insert |
| GET | `/jobs?state=&queue=&limit=` | list |
| GET | `/jobs/{id}` | one job |
| POST | `/jobs/{id}/cancel` | 200 cancelled now, 202 if running and the worker has been told to stop |
| POST | `/jobs/{id}/retry` | send a dead job round again |
| POST | `/workflows` | create a workflow. Rejects cycles, unknown or duplicate steps |
| GET | `/workflows` | recent workflows with progress |
| GET | `/workflows/{id}` | workflow state, its graph and all its steps with results |
| PUT / DELETE | `/limits/{kind}` | set or remove a rate limit, `{"per_second": 10, "burst": 20}` |
| PUT / DELETE | `/schedules/{name}` | create, replace or remove a cron schedule |
| GET | `/limits`, `/schedules`, `/queues`, `/metrics`, `/health` | |
| GET | `/ui` | the web ui |

## Observability

- **Traces.** Every request and every job attempt is a span. A job's span is a child of the request that enqueued it, through a `traceparent` saved on the row, so retries hours later still land in the original trace.
- **Metrics.** Enqueued, finished by outcome (succeeded, failed, cancelled, lost lease), run time and wait-before-pickup histograms, jobs reaped, throttled and archived, completion batch sizes, queue depth by state, and the age of the oldest due job per queue.
- **Alerts** ([`deploy/alerts.yml`](deploy/alerts.yml), checked with `promtool` in CI): a queue falling behind, dead jobs piling up, workers dying (leases expiring), and a job kind failing too often.

## Tests and load

```bash
docker compose up -d postgres
DATABASE_URL=postgres://conveyor:conveyor@localhost:5432/conveyor cargo test
```

![Tests](docs/images/tests.png)

Every integration test gets its own fresh database. The queue tests cover exclusive claims under eight racing workers, stale leases, retries, backoff, dedupe races, priority order and cancelling. The worker tests cover crash recovery, lost leases, panics, drain on shutdown and cron firing once across six concurrent tickers. The workflow tests include the two-parents race, which fails without the row lock in the trigger. The handler tests cover cancelling mid-run, results flowing between steps, and the exactly-once crash test next to its naive twin. Then there are rate limits under a crowd of workers, retention and partition drops, and the client against a live router.

**Property tests** (`tests/props.rs`) generate random sequences of enqueue, claim, complete, fail, heartbeat, expire and reap, cancel, release and retry, from three pretend workers holding stale leases on purpose. After every step they check the rules: nothing lost, attempts in range, every running job has exactly one lease, nothing else holds one, a stale lease can never complete, fail or heartbeat, and a succeeded job never changes again. CI runs 256 sequences. Sabotaging the lease check in `complete` makes proptest fail and shrink to a short sequence that shows exactly how.

- `load/chaos.sh`: kill -9 workers and restart Postgres under load, then check every job.
- `load/bench.sh`: drain throughput across worker counts, plus idle pickup latency.
- `load/bench-completions.sh`: one update per job vs batched completions.
- `load/traffic.py`: steady mixed traffic for the dashboards.

## Notes from building it

- The biggest performance win was reading a query plan, not writing clever code. `queue = any(...)` looked harmless and made every claim scan the whole backlog.
- Jaeger's clock skew adjuster "fixed" my traces by moving short job spans back inside the request that enqueued them, so retries looked like they ran before their parents. Nothing was wrong with the queue. Async children just outlive their parents, so the adjuster is turned off in [`deploy/jaeger.yml`](deploy/jaeger.yml).
- Spawning the heartbeat as a detached task was a quiet bug. When a job's future got dropped, the heartbeat kept the lease alive forever. Both helper tasks now abort when their job does, and a test kills a worker mid job to prove it.
- A counter that first appears already at 3 shows up as zero in `rate()`. The reaped counter is registered at zero on startup.
- The first version of the archiver took 4 seconds a pass to find nothing, because finding "old finished jobs" scanned the whole table. A partial index on `finished_at` for finished states fixed it. The benchmark caught it as a slow query warning.

## Known limitations

- Execution is at least once. Database effects can be made exactly once with `ctx.transaction()`. Calls to outside services still need their own idempotency key, for example the job id.
- Workflow steps don't use batched completions (see above).
- One Postgres is the ceiling. On this hardware that's several thousand jobs per second. Past that you'd shard queues across databases.
- The UI has no auth. Put it behind whatever already guards your internal tools.

## License

MIT
