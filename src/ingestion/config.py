"""Configuration for synthetic data generation and DuckDB ingestion."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def default_db_path() -> Path:
    """Resolve DuckDB warehouse path from WAREHOUSE_DB_PATH or default repo location."""
    env_path = os.getenv("WAREHOUSE_DB_PATH")
    if env_path:
        return Path(env_path)
    return REPO_ROOT / "warehouse.duckdb"


@dataclass(frozen=True)
class IngestionConfig:
    """Deterministic configuration for generating and loading raw warehouse tables."""

    seed: int = 42
    num_users: int = 10_000
    start_date: date = date(2025, 1, 1)
    end_date: date = date(2025, 12, 31)
    duplicate_webhook_rate: float = 0.04
    late_event_rate: float = 0.08
    dirty_field_rate: float = 0.02
    db_path: Path = field(default_factory=default_db_path)
