PYTHON ?= python
DBT ?= dbt

.PHONY: setup ingest dbt-build dbt-test test lint clean

setup:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

ingest:
	$(PYTHON) -m ingestion.pipeline

dbt-build:
	DBT_SEND_ANONYMOUS_USAGE_STATS=false $(DBT) build --project-dir dbt_project --profiles-dir dbt_project --no-version-check

dbt-test:
	DBT_SEND_ANONYMOUS_USAGE_STATS=false $(DBT) test --project-dir dbt_project --profiles-dir dbt_project --no-version-check

test:
	$(PYTHON) -m pytest -v

lint:
	$(PYTHON) -m ruff check src tests

clean:
	rm -rf warehouse.duckdb warehouse.duckdb.wal exports/ .pytest_cache/ .ruff_cache/ dbt_project/target/ dbt_project/logs/
