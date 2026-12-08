"""Lightweight structural tests for Airflow DAG & Docker Compose configuration.

Validates DAG Python syntax, required serialized task graph, single-writer safeguards,
and Docker Compose volume isolation without requiring heavy apache-airflow in CI venvs.
"""

from __future__ import annotations

import ast
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = REPO_ROOT / "airflow" / "dags" / "subscription_elt_dag.py"
COMPOSE_FILE = REPO_ROOT / "airflow" / "docker-compose.yml"
DOCKERFILE = REPO_ROOT / "airflow" / "Dockerfile"


def test_airflow_dag_syntax_and_guardrails() -> None:
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None

    expected_tasks = [
        "ingest_raw_data",
        "dbt_run_staging",
        "dbt_snapshot",
        "dbt_run_downstream",
        "dbt_test",
        "export_bi_extracts",
    ]
    for task_id in expected_tasks:
        assert f'task_id="{task_id}"' in source, f"Missing expected Airflow task: {task_id}"

    assert "max_active_runs=1" in source
    assert "catchup=False" in source
    assert 'dag_id="subscription_elt_pipeline"' in source


def test_docker_compose_enforces_single_writer_and_volume_isolation() -> None:
    cfg = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))
    svc = cfg["services"]["airflow"]
    env = svc["environment"]

    assert env["AIRFLOW__CORE__EXECUTOR"] == "SequentialExecutor"
    assert str(env["AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG"]) == "1"
    assert env["WAREHOUSE_DB_PATH"].startswith("/opt/airflow/warehouse/")
    assert "duckdb_data" in cfg["volumes"]
    assert DOCKERFILE.exists()
