PYTHON ?= python

.PHONY: setup ingest test lint clean

setup:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

ingest:
	$(PYTHON) -m ingestion.pipeline

test:
	$(PYTHON) -m pytest -v

lint:
	$(PYTHON) -m ruff check src tests

clean:
	rm -rf warehouse.duckdb warehouse.duckdb.wal exports/ .pytest_cache/ .ruff_cache/
