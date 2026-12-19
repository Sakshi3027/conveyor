#!/usr/bin/env bash
# one worker process, 50k no-op jobs, completions one update per job vs batched.
# runs the binary directly against the compose postgres.
set -euo pipefail
cd "$(dirname "$0")/.."
N=${N:-50000}
BIN=${BIN:-target/release/conveyor}
DB=postgres://conveyor:conveyor@localhost:5432/conveyor
out=load/results/completions.csv
echo "batched,concurrency,jobs,seconds,jobs_per_sec" > $out

CONVEYOR_QUEUES="" CONVEYOR_ADDR=127.0.0.1:8099 RUST_LOG=warn $BIN & api=$!
trap 'kill $api 2>/dev/null' EXIT
until curl -sf localhost:8099/health >/dev/null; do sleep 0.2; done

for conc in 16 64; do
  for batched in 0 1; do
    psql -q $DB -c "truncate jobs cascade" 2>/dev/null
    for _ in $(seq $((N / 10000))); do
      python3 -c 'import json;print(json.dumps([{"kind":"noop"}]*10000))' \
        | curl -sf -XPOST localhost:8099/jobs/batch -H 'content-type: application/json' -d @- >/dev/null
    done
    t0=$(date +%s.%N)
    CONVEYOR_QUEUES="default:$conc" CONVEYOR_BATCH_COMPLETE=$batched CONVEYOR_ADDR=127.0.0.1:8098 RUST_LOG=warn $BIN & w=$!
    while [ "$(psql -qAt $DB -c "select count(*) from jobs where state <> 'succeeded'")" -gt 0 ]; do sleep 0.1; done
    t1=$(date +%s.%N)
    kill $w; wait $w 2>/dev/null || true
    python3 -c "print(f'$batched,$conc,$N,{$t1-$t0:.2f},{$N/($t1-$t0):.0f}')" | tee -a $out
  done
done
