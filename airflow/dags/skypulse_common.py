"""Shared settings and helpers for the SkyPulse DAGs."""
from __future__ import annotations

import os
from datetime import timedelta

TRINO_HOST = os.environ.get("TRINO_HOST", "trino")
TRINO_PORT = int(os.environ.get("TRINO_PORT", "8080"))
CONNECT_URL = os.environ.get("CONNECT_URL", "http://connect1:8083")
DBT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_BIN = os.environ.get("DBT_BIN", "dbt")
REPORTS_DIR = os.environ.get("REPORTS_DIR", "/opt/airflow/reports")

PG_DSN = (f"host={os.environ.get('PG_HOST', 'pg-primary')} port=5432 "
          f"dbname={os.environ.get('POSTGRES_DB', 'skypulse')} "
          f"user={os.environ.get('POSTGRES_USER', 'skypulse')} "
          f"password={os.environ.get('POSTGRES_PASSWORD', 'skypulse')}")

DEFAULT_ARGS = {
    "owner": "skypulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

# Medallion tables maintained by the maintenance DAG
ICEBERG_TABLES = [
    "bronze.live_positions", "bronze.flights", "bronze.airports", "bronze.airlines",
    "silver.positions", "silver.flights", "silver.airports", "silver.airlines",
    "gold.traffic_hourly", "gold.airport_daily", "gold.route_daily", "gold.airline_daily",
]


def trino_query(sql: str, with_columns: bool = False):
    """Run one statement on Trino; returns rows (and column names if with_columns)."""
    import trino  # imported lazily so DAG parsing stays fast

    conn = trino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT, user="airflow", catalog="iceberg")
    try:
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        return (rows, [d[0] for d in cur.description]) if with_columns else rows
    finally:
        conn.close()


def files_table(table: str) -> str:
    """'silver.flights' -> iceberg.silver."flights$files" (Iceberg metadata table)."""
    schema, name = table.split(".")
    return f'iceberg.{schema}."{name}$files"'


def dbt_cmd(args: str) -> str:
    """dbt command with per-run target/log dirs so concurrent runs never share state."""
    return (f"cd {DBT_DIR} && {DBT_BIN} {args} --profiles-dir {DBT_DIR} "
            "--target-path /tmp/dbt/{{ run_id | replace(':', '_') | replace('+', '_') }}/target "
            "--log-path /tmp/dbt/{{ run_id | replace(':', '_') | replace('+', '_') }}/logs")
