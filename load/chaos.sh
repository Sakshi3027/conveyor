#!/usr/bin/env bash
# enqueue a pile of jobs, then keep killing workers (kill -9, no goodbye) and
# restart postgres once halfway, while the jobs run. at the end every job must
# be succeeded: nothing lost, nothing stuck, nothing finished twice.
set -euo pipefail
cd "$(dirname "$0")/.."

JOBS=${JOBS:-10000}
WORKERS=${WORKERS:-3}
KILL_EVERY=${KILL_EVERY:-2}
export CONVEYOR_LEASE_MS=${CONVEYOR_LEASE_MS:-3000}
API=http://localhost:8080
psql() { docker compose exec -T postgres psql -U conveyor -qAt -c "$1"; }

docker compose up -d --no-build --scale worker="$WORKERS" >/dev/null
until curl -sf $API/health >/dev/null; do sleep 0.5; done
psql "truncate jobs cascade" >/dev/null

echo "enqueueing $JOBS jobs"
python3 - "$JOBS" <<'PY' | curl -sf -XPOST $API/jobs/batch -H 'content-type: application/json' -d @- >/dev/null
import json, random, sys
n = int(sys.argv[1])
print(json.dumps([{"kind": "sleep", "max_attempts": 20, "payload": {"ms": random.randint(50, 400)}} for _ in range(n)]))
PY

kills=0
pg_restarted=0
start=$(date +%s)
while true; do
    left=$(psql "select count(*) from jobs where state in ('queued','running')")
    done_=$(psql "select count(*) from jobs where state = 'succeeded'")
    printf '\r%5ss  done %5s  left %5s  workers killed %3s' $(( $(date +%s) - start )) "$done_" "$left" "$kills"
    [ "$left" -eq 0 ] && break

    victim=$(docker compose ps -q worker | shuf -n1)
    docker kill -s KILL "$victim" >/dev/null 2>&1 && kills=$((kills + 1))
    if [ $pg_restarted -eq 0 ] && [ "$done_" -gt $((JOBS / 2)) ]; then
        docker compose restart postgres >/dev/null 2>&1; pg_restarted=1
        until psql "select 1" >/dev/null 2>&1; do sleep 0.5; done
    fi
    sleep "$KILL_EVERY"
    docker compose up -d --no-build --scale worker="$WORKERS" >/dev/null 2>&1
done
echo

echo
echo "jobs:              $JOBS"
echo "workers killed:    $kills (kill -9)"
echo "postgres restarts: $pg_restarted"
psql "select 'succeeded:         ' || count(*) filter (where state = 'succeeded') from jobs"
psql "select 'dead:              ' || count(*) filter (where state = 'dead') from jobs"
psql "select 'missing:           ' || ($JOBS - count(*)) from jobs"
psql "select 'ran more than once: ' || count(*) filter (where attempts > 1) || ' (picked up again after their worker died)' from jobs"
stale=$(docker compose logs worker 2>/dev/null | grep -c "result dropped" || true)
echo "stale finishes ignored: $stale"
