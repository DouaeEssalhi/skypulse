"""Bronze -> Silver -> Gold transformations with dbt (every 15 minutes).

source freshness  -> fails fast if the CDC stream stopped (Bronze not updated)
silver build      -> models + data tests + unit tests of the Silver layer
gold build        -> models + tests of the Gold layer; publishes the `gold` asset,
                     which triggers the analytics report DAG (data-aware scheduling)
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

from skypulse_common import DEFAULT_ARGS, dbt_cmd

GOLD_ASSET = Asset("trino://trino:8080/iceberg/gold")

with DAG(
    dag_id="skypulse_medallion",
    description="dbt: Bronze (raw CDC) -> Silver (clean current state / history) -> Gold (analytics)",
    schedule=timedelta(minutes=15),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,              # incremental models must not run concurrently
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(minutes=30),
    tags=["skypulse", "dbt", "medallion"],
) as dag:
    freshness = BashOperator(
        task_id="bronze_source_freshness",
        bash_command=dbt_cmd("source freshness"),
    )
    silver = BashOperator(
        task_id="silver_build",
        bash_command=dbt_cmd("build --select path:models/silver path:tests"),
    )
    gold = BashOperator(
        task_id="gold_build",
        bash_command=dbt_cmd("build --select path:models/gold"),
        outlets=[GOLD_ASSET],
    )
    freshness >> silver >> gold
