"""Idempotent DuckDB raw-layer loader and anomaly audit."""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)

EXPECTED_SCHEMAS: dict[str, list[str]] = {
    "plan_catalog": ["plan_id", "plan_name", "billing_interval", "price_cents", "is_active"],
    "users": [
        "user_id",
        "device_id",
        "created_at",
        "acquisition_channel",
        "country",
        "ingested_at",
    ],
    "subscriptions": [
        "subscription_id",
        "user_id",
        "plan_id",
        "status",
        "started_at",
        "ended_at",
        "updated_at",
        "ingested_at",
    ],
    "invoices": [
        "invoice_id",
        "subscription_id",
        "user_id",
        "invoice_type",
        "amount_cents",
        "currency",
        "invoice_date",
        "ingested_at",
    ],
    "events": [
        "event_id",
        "device_id",
        "user_id",
        "event_name",
        "platform",
        "event_timestamp",
        "ingested_at",
    ],
}


def validate_schemas(tables: dict[str, pd.DataFrame]) -> None:
    """Validate that all required raw tables and columns exist before writing to DuckDB."""
    missing_tables = set(EXPECTED_SCHEMAS) - set(tables)
    if missing_tables:
        raise ValueError(f"Missing required raw tables: {sorted(missing_tables)}")

    for table_name, expected_cols in EXPECTED_SCHEMAS.items():
        actual_cols = list(tables[table_name].columns)
        if actual_cols != expected_cols:
            raise ValueError(
                f"Schema mismatch on '{table_name}': expected {expected_cols}, got {actual_cols}"
            )


def load_tables_to_duckdb(tables: dict[str, pd.DataFrame], db_path: Path) -> dict[str, int]:
    """Idempotently load DataFrames into DuckDB `raw.*` tables via CREATE OR REPLACE."""
    validate_schemas(tables)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    row_counts: dict[str, int] = {}
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        for table_name, df in tables.items():
            temp_view = f"__tmp_{table_name}"
            con.register(temp_view, df)
            con.execute(f"CREATE OR REPLACE TABLE raw.{table_name} AS SELECT * FROM {temp_view}")
            con.unregister(temp_view)
            count = con.execute(f"SELECT COUNT(*) FROM raw.{table_name}").fetchone()[0]
            row_counts[table_name] = int(count)
            logger.info("Loaded raw.%s (%d rows)", table_name, count)

    return row_counts


def audit_raw_anomalies(db_path: Path) -> dict[str, int]:
    """Query DuckDB raw tables to quantify injected real-world data anomalies."""
    with duckdb.connect(str(db_path), read_only=True) as con:
        dup_invoices = con.execute(
            """
            SELECT COUNT(*) - COUNT(DISTINCT invoice_id)
            FROM raw.invoices
            """
        ).fetchone()[0]

        dup_subscriptions = con.execute(
            """
            SELECT COUNT(*) - COUNT(DISTINCT (subscription_id, plan_id, status, updated_at))
            FROM raw.subscriptions
            """
        ).fetchone()[0]

        pre_auth_events = con.execute(
            """
            SELECT COUNT(*)
            FROM raw.events
            WHERE user_id IS NULL
            """
        ).fetchone()[0]

        late_events_gt_24h = con.execute(
            """
            SELECT COUNT(*)
            FROM raw.events
            WHERE DATE_DIFF('hour', event_timestamp, ingested_at) >= 24
            """
        ).fetchone()[0]

        refund_and_chargebacks = con.execute(
            """
            SELECT COUNT(*)
            FROM raw.invoices
            WHERE invoice_type IN ('refund', 'chargeback') AND amount_cents < 0
            """
        ).fetchone()[0]

        dirty_platforms = con.execute(
            """
            SELECT COUNT(*)
            FROM raw.events
            WHERE platform IS NULL OR platform NOT IN ('ios', 'android', 'web')
            """
        ).fetchone()[0]

        dirty_countries = con.execute(
            """
            SELECT COUNT(*)
            FROM raw.users
            WHERE country IS NULL OR country NOT IN ('US', 'CA', 'GB', 'DE', 'AU', 'FR')
            """
        ).fetchone()[0]

    return {
        "duplicate_invoice_webhooks": int(dup_invoices),
        "duplicate_subscription_webhooks": int(dup_subscriptions),
        "pre_auth_anonymous_events": int(pre_auth_events),
        "late_arriving_events_24h_plus": int(late_events_gt_24h),
        "refund_and_chargeback_rows": int(refund_and_chargebacks),
        "dirty_event_platforms": int(dirty_platforms),
        "dirty_user_countries": int(dirty_countries),
    }
