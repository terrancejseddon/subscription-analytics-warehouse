PYTHON ?= python
DBT ?= dbt

.PHONY: setup ingest dbt-build dbt-test export-bi test lint ci-local clean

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
	$(PYTHON) -m ruff check src tests

ci-local: lint test ingest dbt-build export-bi

clean:
	rm -rf warehouse.duckdb warehouse.duckdb.wal exports/ .pytest_cache/ .ruff_cache/ dbt_project/target/ dbt_project/logs/
