"""Export dbt Kimball mart tables from DuckDB to CSV (Tableau Public) and Parquet."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import duckdb

from ingestion.config import REPO_ROOT, default_db_path

logger = logging.getLogger(__name__)

MART_SCHEMA = "main_marts"
EXPORT_TABLES: tuple[str, ...] = (
    "dim_date",
    "dim_plans",
    "dim_users",
    "fct_invoices",
    "mart_monthly_mrr_waterfall",
    "mart_retention_cohorts",
)


def default_output_dir() -> Path:
    return REPO_ROOT / "exports"


def export_marts(
    db_path: Path,
    output_dir: Path,
    tables: tuple[str, ...] = EXPORT_TABLES,
    schema: str = MART_SCHEMA,
) -> dict[str, int]:
    """Export curated dbt mart tables to both CSV and Parquet files."""
    if not db_path.exists():
        raise FileNotFoundError(
            f"DuckDB database not found at '{db_path}'. Run ingestion and dbt build first."
        )

    csv_dir = output_dir / "csv"
    parquet_dir = output_dir / "parquet"
    csv_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir.mkdir(parents=True, exist_ok=True)

    exported_counts: dict[str, int] = {}
    with duckdb.connect(str(db_path), read_only=True) as con:
        existing_rows = con.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = ?
            """,
            [schema],
        ).fetchall()
        existing_tables = {row[0] for row in existing_rows}

        missing = [t for t in tables if t not in existing_tables]
        if missing:
            raise RuntimeError(
                f"Missing mart tables in schema '{schema}': {missing}. "
                "Run `dbt build` before exporting BI extracts."
            )

        for table_name in tables:
            fqn = f"{schema}.{table_name}"
            row_count = int(con.execute(f"SELECT COUNT(*) FROM {fqn}").fetchone()[0])
            if row_count == 0:
                raise RuntimeError(f"Refusing to export empty mart table '{fqn}'.")

            csv_path = (csv_dir / f"{table_name}.csv").as_posix()
            pq_path = (parquet_dir / f"{table_name}.parquet").as_posix()

            con.execute(f"COPY (SELECT * FROM {fqn}) TO '{csv_path}' (FORMAT CSV, HEADER true)")
            con.execute(f"COPY (SELECT * FROM {fqn}) TO '{pq_path}' (FORMAT PARQUET)")

            exported_counts[table_name] = row_count
            logger.info("Exported %s (%d rows) -> CSV & Parquet", fqn, row_count)

    return exported_counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export dbt mart tables from DuckDB to CSV and Parquet for BI tools."
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=default_db_path(),
        help="Path to DuckDB warehouse file (defaults to WAREHOUSE_DB_PATH or ./warehouse.duckdb).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=default_output_dir(),
        help="Directory for CSV/Parquet extracts (default: ./exports).",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = parse_args()
    counts = export_marts(db_path=args.db_path, output_dir=args.output_dir)

    print("\n=== BI Mart Export Summary ===")
    print(f"Output directory: {args.output_dir}")
    for table, count in counts.items():
        print(f"  {table:<32} {count:>10,} rows (CSV + Parquet)")


if __name__ == "__main__":
    main()
