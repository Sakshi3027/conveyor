# writes dashboards/conveyor.json. editing json by hand is miserable
import json

def ts(title, exprs, x, y, w=12, h=8, unit="short"):
    return {
        "type": "timeseries", "title": title, "datasource": {"uid": "prom"},
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 2, "fillOpacity": 8}}},
        "targets": [{"expr": e, "legendFormat": l, "refId": chr(65 + i)} for i, (e, l) in enumerate(exprs)],
    }

def stat(title, expr, x, unit="short", color="#5794f2"):
    return {
        "type": "stat", "title": title, "datasource": {"uid": "prom"},
        "gridPos": {"x": x, "y": 0, "w": 6, "h": 4},
        "fieldConfig": {"defaults": {"unit": unit, "color": {"mode": "fixed", "fixedColor": color},
                                     "thresholds": {"mode": "absolute", "steps": [{"color": color, "value": None}]}}},
        "options": {"colorMode": "value", "graphMode": "area"},
        "targets": [{"expr": expr, "refId": "A"}],
    }

q = lambda p: f'histogram_quantile({p}, sum by (le) (rate(conveyor_job_duration_seconds_bucket[1m])))'
panels = [
    stat("jobs/s", 'sum(rate(conveyor_jobs_finished_total[1m]))', 0, "ops"),
    # every process samples the same table, so collapse instances with max, not sum
    stat("queued", 'sum(max by (queue) (conveyor_queue_depth{state="queued"}))', 6),
    stat("oldest due job", 'max(conveyor_queue_lag_seconds)', 12, "s"),
    stat("dead", 'sum(max by (queue) (conveyor_queue_depth{state="dead"}))', 18, color="#f2495c"),
    ts("finished by outcome", [('sum by (outcome) (rate(conveyor_jobs_finished_total[1m]))', '{{outcome}}')], 0, 4, unit="ops"),
    ts("queue depth", [('max by (queue, state) (conveyor_queue_depth{state=~"queued|running|blocked"})', '{{queue}} {{state}}')], 12, 4),
    ts("run time", [(q(0.5), "p50"), (q(0.95), "p95"), (q(0.99), "p99")], 0, 12, unit="s"),
    ts("wait before pickup", [('histogram_quantile(0.95, sum by (le, queue) (rate(conveyor_job_wait_seconds_bucket[1m])))', 'p95 {{queue}}')], 12, 12, unit="s"),
    ts("reaped (worker died mid job)", [('sum(increase(conveyor_jobs_reaped_total[1m]))', 'reaped')], 0, 20),
    ts("enqueued by kind", [('sum by (kind) (rate(conveyor_jobs_enqueued_total[1m]))', '{{kind}}')], 12, 20, unit="ops"),
]
dash = {"uid": "conveyor", "title": "conveyor", "refresh": "5s", "time": {"from": "now-15m", "to": "now"},
        "schemaVersion": 39, "panels": panels}
json.dump(dash, open("deploy/grafana/dashboards/conveyor.json", "w"), indent=2)
