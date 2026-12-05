"""Generates dashboards/skypulse.json (provisioned into Grafana). Run: python3 build_dashboard.py"""
import json
import os

DS = {"type": "prometheus", "uid": "prometheus"}
panels, y = [], 0
_id = 0


def nid():
    global _id
    _id += 1
    return _id


def row(title):
    global y
    panels.append({"type": "row", "title": title, "id": nid(), "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []})
    y += 1


def stat(title, expr, x, w=4, h=4, unit="short", thresholds=None, mappings=None, desc=""):
    steps = thresholds or [{"color": "text", "value": None}]
    panels.append({
        "type": "stat", "title": title, "id": nid(), "datasource": DS, "description": desc,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "targets": [{"refId": "A", "expr": expr, "datasource": DS, "instant": True}],
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                    "colorMode": "background" if thresholds else "value", "graphMode": "none",
                    "textMode": "value_and_name" if mappings else "value", "justifyMode": "auto"},
        "fieldConfig": {"defaults": {"unit": unit, "mappings": mappings or [],
                                     "thresholds": {"mode": "absolute", "steps": steps}},
                        "overrides": []},
    })


def ts(title, targets, x, w=12, h=7, unit="short", desc=""):
    panels.append({
        "type": "timeseries", "title": title, "id": nid(), "datasource": DS, "description": desc,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": l, "datasource": DS}
                    for i, (e, l) in enumerate(targets)],
        "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 2, "fillOpacity": 0,
                                                              "showPoints": "never", "spanNulls": True}},
                        "overrides": []},
    })


GOOD, WARN, BAD = "#008a17", "#f2a600", "#d03b3b"
UPDOWN = [{"type": "value", "options": {"0": {"text": "DOWN", "color": BAD},
                                        "1": {"text": "UP", "color": GOOD}}}]

# ---------------------------------------------------------------- 1. ingestion
row("1 · Ingestion (OpenSky → PostgreSQL)")
stat("Aircraft in last snapshot", "skypulse_poller_aircraft", 0)
stat("Open flights (AIRBORNE)", "skypulse_poller_open_flights", 4)
stat("Seconds since last snapshot", "time() - skypulse_poller_last_snapshot_timestamp_seconds", 8,
     unit="s", thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 180},
                           {"color": BAD, "value": 300}],
     desc="Alert PollerStalled fires above 300 s")
stat("Snapshot errors (1 h)", 'sum(increase(skypulse_poller_snapshots_total{status="error"}[1h])) or vector(0)', 12,
     thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}, {"color": BAD, "value": 5}])
stat("Write latency p95", "histogram_quantile(0.95, sum by (le) (rate(skypulse_poller_apply_seconds_bucket[5m])))",
     16, unit="s")
stat("OpenSky credits left", "skypulse_poller_opensky_credits_remaining", 20,
     mappings=[{"type": "value", "options": {"0": {"text": "n/a (not live)"}}}],
     desc="Only in live mode (X-Rate-Limit-Remaining header)")
y += 4
ts("CDC events produced per second (OLTP writes)",
   [('sum by (kind) (rate(skypulse_poller_changes_total[2m]))', "{{kind}}")], 0,
   desc="Every INSERT/UPDATE/DELETE becomes one Debezium event")
ts("Rows in the OLTP tables", [("skypulse_oltp_live_positions", "live_positions"),
                               ("skypulse_oltp_open_flights", "open flights")], 12)
y += 7

# ---------------------------------------------------------------- 2. postgres
row("2 · PostgreSQL replication and CDC slot")
stat("Standbys streaming", "count(pg_standby_replay_lag_bytes) or vector(0)", 0,
     thresholds=[{"color": BAD, "value": None}, {"color": WARN, "value": 1}, {"color": GOOD, "value": 2}],
     desc="Expected: 2 (pg-replica1, pg-replica2)")
stat("Debezium slot", "max(pg_cdc_slot_active)", 4, mappings=UPDOWN,
     thresholds=[{"color": BAD, "value": None}, {"color": GOOD, "value": 1}])
stat("CDC slot lag", "max(pg_cdc_slot_lag_bytes)", 8, unit="bytes",
     desc="WAL produced but not yet read by Debezium")
stat("Primary up", 'pg_up', 12, mappings=UPDOWN,
     thresholds=[{"color": BAD, "value": None}, {"color": GOOD, "value": 1}])
y += 4
ts("Standby replay lag (bytes)", [("pg_standby_replay_lag_bytes", "{{application_name}}")], 0, unit="bytes")
ts("CDC slot lag (bytes)", [("pg_cdc_slot_lag_bytes", "{{slot_name}}")], 12, unit="bytes")
y += 7

# ---------------------------------------------------------------- 3. kafka
row("3 · Kafka and the Iceberg sink")
stat("Brokers", "kafka_brokers", 0,
     thresholds=[{"color": BAD, "value": None}, {"color": WARN, "value": 2}, {"color": GOOD, "value": 3}])
stat("Under-replicated partitions", "sum(kafka_topic_partition_under_replicated_partition)", 4,
     thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}])
stat("Lakehouse lag (events)", 'sum(kafka_consumergroup_lag{consumergroup="connect-skypulse-iceberg-sink"})', 8,
     desc="CDC events in Kafka not yet committed to Iceberg; saw-tooth with the commit interval")
stat("CDC events/s into Kafka",
     'sum(rate(kafka_topic_partition_current_offset{topic=~"skypulse\\\\.public\\\\..*"}[2m]))', 12, unit="ops")
y += 4
ts("Messages in per topic (/s)",
   [('sum by (topic) (rate(kafka_topic_partition_current_offset{topic=~"skypulse\\\\.public\\\\..*"}[2m]))',
     "{{topic}}")], 0, unit="ops")
ts("Iceberg sink consumer lag (events not yet in the lakehouse)",
   [('sum by (topic) (kafka_consumergroup_lag{consumergroup="connect-skypulse-iceberg-sink"})', "{{topic}}")], 12)
y += 7

# ---------------------------------------------------------------- 4. minio
row("4 · MinIO object storage")
stat("Nodes online", "max(minio_cluster_nodes_online_total)", 0,
     thresholds=[{"color": BAD, "value": None}, {"color": WARN, "value": 2}, {"color": GOOD, "value": 3}])
stat("Drives offline", "max(minio_cluster_drive_offline_total)", 4,
     thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}, {"color": BAD, "value": 4}],
     desc="EC:3 over 6 drives: up to 3 drives can be lost")
stat("Warehouse size", 'max(minio_bucket_usage_total_bytes{bucket="warehouse"})', 8, unit="bytes")
stat("Objects in warehouse", 'max(minio_bucket_usage_object_total{bucket="warehouse"})', 12)
y += 4
ts("S3 requests per second (by API)",
   [("sum by (api) (rate(minio_s3_requests_total[2m]))", "{{api}}")], 0, unit="reqps")
ts("Warehouse size", [('max(minio_bucket_usage_total_bytes{bucket="warehouse"})', "warehouse")], 12,
   unit="bytes")
y += 7

# ---------------------------------------------------------------- 5. targets
row("5 · Scrape targets")
panels.append({
    "type": "table", "title": "Component health (Prometheus `up`)", "id": nid(), "datasource": DS,
    "gridPos": {"h": 8, "w": 24, "x": 0, "y": y},
    "targets": [{"refId": "A", "expr": "up", "format": "table", "instant": True, "datasource": DS}],
    "transformations": [{"id": "organize", "options": {
        "excludeByName": {"Time": True, "__name__": True},
        "renameByName": {"Value": "status", "job": "component", "instance": "instance"}}}],
    "fieldConfig": {"defaults": {}, "overrides": [{
        "matcher": {"id": "byName", "options": "status"},
        "properties": [{"id": "mappings", "value": UPDOWN},
                       {"id": "custom.cellOptions", "value": {"type": "color-background"}}]}]},
})

dashboard = {
    "uid": "skypulse", "title": "SkyPulse platform", "tags": ["skypulse"], "timezone": "browser",
    "schemaVersion": 39, "version": 1, "refresh": "15s",
    "time": {"from": "now-1h", "to": "now"}, "panels": panels,
}
out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards", "skypulse.json")
with open(out, "w") as f:
    json.dump(dashboard, f, indent=1)
print(f"wrote {out} ({len(panels)} panels)")
