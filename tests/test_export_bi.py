"""Unit tests for BI mart CSV/Parquet export module."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import pytest

from ingestion.export_bi import EXPORT_TABLES, MART_SCHEMA, export_marts


def _seed_mock_marts(db_path: Path) -> None:
    with duckdb.connect(str(db_path)) as con:
        con.execute(f"CREATE SCHEMA {MART_SCHEMA}")
        for idx, table_name in enumerate(EXPORT_TABLES, start=1):
            con.execute(
                f"""
                CREATE TABLE {MART_SCHEMA}.{table_name} AS
                SELECT {idx} AS id, '{table_name}' AS label, 12.34::DECIMAL(12, 2) AS metric
                """
            )


def test_export_marts_writes_csv_and_parquet(tmp_path: Path) -> None:
    db_path = tmp_path / "mock.duckdb"
    out_dir = tmp_path / "exports"
    _seed_mock_marts(db_path)

    counts = export_marts(db_path=db_path, output_dir=out_dir)

    assert set(counts) == set(EXPORT_TABLES)
    for table_name in EXPORT_TABLES:
        assert counts[table_name] == 1
        csv_file = out_dir / "csv" / f"{table_name}.csv"
        pq_file = out_dir / "parquet" / f"{table_name}.parquet"
        assert csv_file.exists() and csv_file.stat().st_size > 0
        assert pq_file.exists() and pq_file.stat().st_size > 0

        df_csv = pd.read_csv(csv_file)
        df_pq = pd.read_parquet(pq_file)
        assert len(df_csv) == 1
        assert len(df_pq) == 1


def test_export_marts_fails_when_marts_missing(tmp_path: Path) -> None:
    db_path = tmp_path / "empty.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA raw")

    with pytest.raises(RuntimeError, match="Missing mart tables"):
        export_marts(db_path=db_path, output_dir=tmp_path / "exports")


def test_export_marts_fails_when_db_missing(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="DuckDB database not found"):
        export_marts(db_path=tmp_path / "nope.duckdb", output_dir=tmp_path / "exports")
