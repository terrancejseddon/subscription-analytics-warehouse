PYTHON ?= python
DBT ?= dbt

.PHONY: setup ingest dbt-build dbt-test export-bi test lint ci-local airflow-up airflow-down airflow-test-dag clean

setup:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

ingest:
	$(PYTHON) -m ingestion.pipeline

dbt-build:
	DBT_SEND_ANONYMOUS_USAGE_STATS=false $(DBT) build --project-dir dbt_project --profiles-dir dbt_project --no-version-check

dbt-test:
	DBT_SEND_ANONYMOUS_USAGE_STATS=false $(DBT) test --project-dir dbt_project --profiles-dir dbt_project --no-version-check

export-bi:
	$(PYTHON) -m ingestion.export_bi

test:
	$(PYTHON) -m pytest -v

lint:
	$(PYTHON) -m ruff check src tests airflow/dags

ci-local: lint test ingest dbt-build export-bi

airflow-up:
	docker compose -f airflow/docker-compose.yml up --build -d

airflow-down:
	docker compose -f airflow/docker-compose.yml down

airflow-test-dag:
	docker compose -f airflow/docker-compose.yml run --rm airflow bash -c "airflow db migrate && airflow dags test subscription_elt_pipeline 2025-12-31"

clean:
	rm -rf warehouse.duckdb warehouse.duckdb.wal exports/ .pytest_cache/ .ruff_cache/ dbt_project/target/ dbt_project/logs/
