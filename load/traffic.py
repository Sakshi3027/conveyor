# steady mixed traffic for demos and dashboards: mostly short jobs, some slow
# ones, some flaky, the odd one that always fails, and a workflow now and then.
import json, os, random, time, urllib.request

API = os.environ.get("API", "http://localhost:8080")
DURATION = int(os.environ.get("DURATION", "180"))
RATE = int(os.environ.get("RATE", "150"))  # jobs per second, roughly

def post(path, body):
    req = urllib.request.Request(API + path, json.dumps(body).encode(), {"content-type": "application/json"})
    urllib.request.urlopen(req).read()

def one():
    r = random.random()
    if r < 0.70:
        return {"kind": "sleep", "payload": {"ms": random.randint(5, 80)}}
    if r < 0.85:
        return {"kind": "sleep", "queue": "emails", "payload": {"ms": random.randint(100, 600)}}
    if r < 0.97:
        return {"kind": "flaky", "payload": {"fail_rate": 0.4}, "max_attempts": 4}
    return {"kind": "fail", "max_attempts": 2}

end = time.time() + DURATION
tick = 0
while time.time() < end:
    post("/jobs/batch", [one() for _ in range(RATE // 5)])
    tick += 1
    if tick % 25 == 0:
        post("/workflows", {"name": "nightly-report", "steps": [
            {"key": "extract", "kind": "sleep", "payload": {"ms": 200}},
            {"key": "orders", "kind": "sleep", "payload": {"ms": 300}, "depends_on": ["extract"]},
            {"key": "refunds", "kind": "flaky", "payload": {"fail_rate": 0.3}, "depends_on": ["extract"]},
            {"key": "publish", "kind": "noop", "depends_on": ["orders", "refunds"]},
        ]})
    time.sleep(0.2)
