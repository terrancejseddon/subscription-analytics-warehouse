"""Unit and integration tests for synthetic data generation and DuckDB ingestion."""

from __future__ import annotations

from pathlib import Path

import pytest

from ingestion.config import IngestionConfig
from ingestion.generate_data import generate_raw_tables
from ingestion.load_duckdb import (
    EXPECTED_SCHEMAS,
    audit_raw_anomalies,
    load_tables_to_duckdb,
    validate_schemas,
)
from ingestion.pipeline import run_pipeline


def _small_config(tmp_path: Path, seed: int = 42) -> IngestionConfig:
    return IngestionConfig(
        seed=seed,
        num_users=400,
        db_path=tmp_path / "test_warehouse.duckdb",
    )


def test_generation_is_deterministic(tmp_path: Path) -> None:
    cfg = _small_config(tmp_path)
    run_a = generate_raw_tables(cfg)
    run_b = generate_raw_tables(cfg)

    for table_name in EXPECTED_SCHEMAS:
        assert len(run_a[table_name]) == len(run_b[table_name])
        assert list(run_a[table_name].columns) == list(run_b[table_name].columns)

    assert run_a["invoices"]["amount_cents"].sum() == run_b["invoices"]["amount_cents"].sum()


def test_schema_validation_rejects_missing_column(tmp_path: Path) -> None:
    cfg = _small_config(tmp_path)
    tables = generate_raw_tables(cfg)
    tables["users"] = tables["users"].drop(columns=["country"])

    with pytest.raises(ValueError, match="Schema mismatch on 'users'"):
        validate_schemas(tables)


def test_loader_is_idempotent_across_repeated_runs(tmp_path: Path) -> None:
    cfg = _small_config(tmp_path)
    first_counts, first_anomalies = run_pipeline(cfg)
    second_counts, second_anomalies = run_pipeline(cfg)

    assert first_counts == second_counts
    assert first_anomalies == second_anomalies


def test_all_six_production_anomalies_are_injected(tmp_path: Path) -> None:
    cfg = _small_config(tmp_path)
    tables = generate_raw_tables(cfg)
    load_tables_to_duckdb(tables, cfg.db_path)
    anomalies = audit_raw_anomalies(cfg.db_path)

    for metric, count in anomalies.items():
        assert count > 0, f"Expected injected anomaly '{metric}' to be > 0, got {count}"
