"""DAG integrity tests. Run inside the Airflow image:
    docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests -q
"""
import os
import sys

import pytest
from airflow.models import DagBag

DAG_FOLDER = os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags")
sys.path.insert(0, DAG_FOLDER)   # Airflow puts the DAGs folder on sys.path (shared skypulse_common module)


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=DAG_FOLDER)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_present(dagbag):
    assert {"skypulse_medallion", "skypulse_analytics_report", "skypulse_platform_health",
            "skypulse_iceberg_maintenance"} <= set(dagbag.dag_ids)


def test_medallion_order(dagbag):
    dag = dagbag.get_dag("skypulse_medallion")
    assert dag.get_task("bronze_source_freshness").downstream_task_ids == {"silver_build"}
    assert dag.get_task("silver_build").downstream_task_ids == {"gold_build"}
    assert dag.max_active_runs == 1


def test_every_dag_has_tags_and_retries(dagbag):
    for dag_id, dag in dagbag.dags.items():
        if dag_id.startswith("skypulse_"):
            assert dag.tags, dag_id
            assert all(t.retries is not None for t in dag.tasks), dag_id
