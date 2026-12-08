"""Serialized daily ELT Airflow DAG for the PulseStream DuckDB + dbt Core warehouse.

Task execution is strictly sequential with max_active_runs=1 to respect DuckDB's
single-writer constraint, and dbt staging precedes snapshotting so SCD Type 2
operates cleanly on a fresh container volume. BI exports are gated behind dbt test.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

VENV_BIN = "/opt/airflow/dbt_venv/bin"
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/project/dbt_project")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/project/dbt_project")
WAREHOUSE_DB_PATH = os.getenv("WAREHOUSE_DB_PATH", "/opt/airflow/warehouse/warehouse.duckdb")
EXPORTS_DIR = os.getenv("EXPORTS_DIR", "/opt/airflow/exports")

DBT_FLAGS = (
    f"--project-dir {DBT_PROJECT_DIR} "
    f"--profiles-dir {DBT_PROFILES_DIR} "
    "--no-version-check"
)

DEFAULT_ARGS = {
    "owner": "analytics-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="subscription_elt_pipeline",
    description="Daily PulseStream ELT: Python ingestion -> dbt Core (SCD2 + marts + tests) -> BI",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["analytics-engineering", "dbt", "duckdb", "pulsestream"],
) as dag:
    ingest_raw_data = BashOperator(
        task_id="ingest_raw_data",
        bash_command=f"{VENV_BIN}/python -m ingestion.pipeline --db-path {WAREHOUSE_DB_PATH}",
    )

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"{VENV_BIN}/dbt run --select staging {DBT_FLAGS}",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"{VENV_BIN}/dbt snapshot {DBT_FLAGS}",
    )

    dbt_run_downstream = BashOperator(
        task_id="dbt_run_downstream",
        bash_command=f"{VENV_BIN}/dbt run --select intermediate marts {DBT_FLAGS}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{VENV_BIN}/dbt test {DBT_FLAGS}",
    )

    export_bi_extracts = BashOperator(
        task_id="export_bi_extracts",
        bash_command=(
            f"{VENV_BIN}/python -m ingestion.export_bi "
            f"--db-path {WAREHOUSE_DB_PATH} --output-dir {EXPORTS_DIR}"
        ),
    )

    (
        ingest_raw_data
        >> dbt_run_staging
        >> dbt_snapshot
        >> dbt_run_downstream
        >> dbt_test
        >> export_bi_extracts
    )
