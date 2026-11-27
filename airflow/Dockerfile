FROM apache/airflow:3.4.0-python3.12
# dbt lives in its own virtualenv so its dependencies never conflict with Airflow's.
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.11.17 dbt-trino==1.11.0
# Trino client for the Python tasks (health checks, maintenance, reports) + pytest for DAG tests.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" trino==0.336.0 pytest==8.4.1
ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt
