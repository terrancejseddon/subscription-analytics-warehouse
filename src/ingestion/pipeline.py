"""CLI entrypoint for generating and loading raw PulseStream warehouse tables."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from ingestion.config import IngestionConfig, default_db_path
from ingestion.generate_data import generate_raw_tables
from ingestion.load_duckdb import audit_raw_anomalies, load_tables_to_duckdb


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate messy B2C subscription/telemetry data and load into DuckDB."
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=default_db_path(),
        help="Target DuckDB file path (defaults to WAREHOUSE_DB_PATH or ./warehouse.duckdb).",
    )
    parser.add_argument(
        "--num-users",
        type=int,
        default=10_000,
        help="Number of synthetic users to generate (default: 10000).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for deterministic generation (default: 42).",
    )
    return parser.parse_args()


def run_pipeline(config: IngestionConfig) -> tuple[dict[str, int], dict[str, int]]:
    """Run generate -> idempotent DuckDB load -> raw anomaly audit."""
    tables = generate_raw_tables(config)
    row_counts = load_tables_to_duckdb(tables, config.db_path)
    anomalies = audit_raw_anomalies(config.db_path)
    return row_counts, anomalies


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = parse_args()
    config = IngestionConfig(
        seed=args.seed,
        num_users=args.num_users,
        db_path=args.db_path,
    )
    row_counts, anomalies = run_pipeline(config)

    print("\n=== DuckDB Raw Load Summary ===")
    print(f"Database: {config.db_path}")
    for table, count in row_counts.items():
        print(f"  raw.{table:<15} {count:>10,} rows")

    print("\n=== Injected Production Anomalies Audit ===")
    for metric, count in anomalies.items():
        print(f"  {metric:<35} {count:>10,}")


if __name__ == "__main__":
    main()
