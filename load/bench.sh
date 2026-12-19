#!/usr/bin/env bash
# throughput: load N no-op jobs, start workers, time how long they take to drain.
# then pickup latency: trickle single jobs into an idle system and measure
# enqueue -> start.
set -euo pipefail
cd "$(dirname "$0")/.."
N=${N:-50000}
API=http://localhost:8080
psql() { docker compose exec -T postgres psql -U conveyor -qAt -c "$1" 2>/dev/null; }
out=load/results/bench.csv
echo "workers,concurrency,jobs,seconds,jobs_per_sec" > $out

docker compose up -d --no-build --scale worker=0 >/dev/null 2>&1
until curl -sf $API/health >/dev/null; do sleep 0.5; done

for workers in 1 2 4; do
  for conc in 16 64; do
    docker compose up -d --no-build --scale worker=0 >/dev/null 2>&1
    psql "truncate jobs cascade"
    for _ in $(seq $((N / 10000))); do
      python3 -c 'import json;print(json.dumps([{"kind":"noop"}]*10000))' \
        | curl -sf -XPOST $API/jobs/batch -H 'content-type: application/json' -d @- >/dev/null
    done
    CONVEYOR_QUEUES="default:$conc" docker compose up -d --no-build --scale worker=$workers worker >/dev/null 2>&1
    t0=$(date +%s.%N)
    while [ "$(psql "select count(*) from jobs where state <> 'succeeded'")" -gt 0 ]; do sleep 0.2; done
    t1=$(date +%s.%N)
    secs=$(python3 -c "print(round($t1 - $t0, 2))")
    rate=$(python3 -c "print(round($N / ($t1 - $t0)))")
    echo "$workers,$conc,$N,$secs,$rate" | tee -a $out
  done
done

# pickup latency on an idle system
docker compose up -d --no-build --scale worker=1 >/dev/null 2>&1
sleep 3
psql "truncate jobs cascade"
for _ in $(seq 200); do
  curl -sf -XPOST $API/jobs -H 'content-type: application/json' -d '{"kind":"noop"}' >/dev/null
  sleep 0.05
done
sleep 1
psql "select 'pickup latency ms p50 ' || round(percentile_cont(0.5) within group (order by extract(epoch from started_at - created_at) * 1000)::numeric, 1)
           || '  p99 ' || round(percentile_cont(0.99) within group (order by extract(epoch from started_at - created_at) * 1000)::numeric, 1)
      from jobs" | tee load/results/latency.txt
