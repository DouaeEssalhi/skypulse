"""Platform health checks and self-healing (every 5 minutes).

* Kafka Connect: restarts failed connectors/tasks automatically
* PostgreSQL: both standbys streaming, Debezium slot active, WAL retained by the slot bounded
* Lakehouse: Bronze received new CDC data recently (end-to-end liveness)
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, task

from skypulse_common import CONNECT_URL, DEFAULT_ARGS, PG_DSN, trino_query

MAX_SLOT_LAG_BYTES = 1024 ** 3          # alert if Debezium falls 1 GB of WAL behind
MAX_BRONZE_AGE = timedelta(minutes=15)

with DAG(
    dag_id="skypulse_platform_health",
    description="Self-healing for Kafka Connect + replication and freshness checks",
    schedule=timedelta(minutes=5),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0},
    tags=["skypulse", "monitoring"],
) as dag:

    @task
    def heal_kafka_connect() -> dict:
        import requests

        status = requests.get(f"{CONNECT_URL}/connectors?expand=status", timeout=10).json()
        report, restarted = {}, []
        for name, info in status.items():
            st = info["status"]
            states = [st["connector"]["state"]] + [t["state"] for t in st["tasks"]]
            report[name] = states
            if "FAILED" in states:
                requests.post(f"{CONNECT_URL}/connectors/{name}/restart",
                              params={"includeTasks": "true", "onlyFailed": "true"}, timeout=10)
                restarted.append(name)
        print("connector states:", report, "restarted:", restarted)
        expected = {"skypulse-postgres-cdc", "skypulse-iceberg-sink"}
        missing = expected - status.keys()
        if missing:
            raise RuntimeError(f"connectors not registered: {missing} (re-run platform-init)")
        return {"states": report, "restarted": restarted}

    @task
    def check_postgres_replication() -> dict:
        import psycopg

        with psycopg.connect(PG_DSN) as conn:
            standbys = conn.execute(
                "SELECT application_name, state, coalesce(extract(epoch FROM replay_lag), 0) "
                "FROM pg_stat_replication WHERE application_name <> 'Debezium Streaming'").fetchall()
            slots = conn.execute(
                "SELECT slot_name, slot_type, active, "
                "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots").fetchall()
        print("standbys:", standbys)
        print("slots:", slots)
        streaming = [s for s in standbys if s[1] == "streaming"]
        if len(streaming) < 2:
            raise RuntimeError(f"expected 2 streaming standbys, found {len(streaming)}")
        for name, kind, active, lag in slots:
            if kind == "logical" and not active:
                raise RuntimeError(f"logical slot {name} inactive: CDC is not consuming")
            if lag and lag > MAX_SLOT_LAG_BYTES:
                raise RuntimeError(f"slot {name} retains {lag} bytes of WAL")
        return {"standbys": len(streaming), "slots": len(slots)}

    @task
    def check_bronze_freshness() -> str:
        [(age_s,)] = trino_query(
            "SELECT date_diff('second', max(updated_at), current_timestamp) FROM iceberg.bronze.live_positions")
        print(f"newest Bronze position is {age_s}s old")
        if age_s is None or age_s > MAX_BRONZE_AGE.total_seconds():
            raise RuntimeError(f"Bronze is stale ({age_s}s): check poller / Debezium / Iceberg sink")
        return f"{age_s}s"

    heal_kafka_connect() >> [check_postgres_replication(), check_bronze_freshness()]
