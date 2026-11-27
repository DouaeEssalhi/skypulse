"""Daily Iceberg table maintenance through Trino (dynamic task mapping: one task per table).

* optimize          : compacts the many small Parquet files produced by frequent sink commits
* expire_snapshots  : drops snapshots older than the time-travel retention (7 days)
* remove_orphan_files: deletes files no longer referenced by any snapshot
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG, task

from skypulse_common import DEFAULT_ARGS, ICEBERG_TABLES, files_table, trino_query

with DAG(
    dag_id="skypulse_iceberg_maintenance",
    description="Compaction, snapshot expiry and orphan-file cleanup for all medallion tables",
    schedule="17 3 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["skypulse", "iceberg", "maintenance"],
) as dag:

    @task(max_active_tis_per_dag=3)
    def maintain(table: str) -> dict:
        [(files_before,)] = trino_query(f"SELECT count(*) FROM {files_table(table)}")
        trino_query(f"ALTER TABLE iceberg.{table} EXECUTE optimize(file_size_threshold => '64MB')")
        trino_query(f"ALTER TABLE iceberg.{table} EXECUTE expire_snapshots(retention_threshold => '7d')")
        trino_query(f"ALTER TABLE iceberg.{table} EXECUTE remove_orphan_files(retention_threshold => '7d')")
        [(files_after,)] = trino_query(f"SELECT count(*) FROM {files_table(table)}")
        print(f"{table}: data files {files_before} -> {files_after}")
        return {"table": table, "files_before": files_before, "files_after": files_after}

    maintain.expand(table=ICEBERG_TABLES)
