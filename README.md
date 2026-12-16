# Subscription & Telemetry Analytics Warehouse (`PulseStream`)

[![CI — Lint, Test, and dbt Build](https://github.com/TerranceJSeddon/subscription-analytics-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/TerranceJSeddon/subscription-analytics-warehouse/actions/workflows/ci.yml)
[![Tableau Public Dashboard](https://img.shields.io/badge/Tableau%20Public-Interactive%20Dashboard-E97627?logo=tableau&logoColor=white)](https://public.tableau.com/app/profile/terrance.seddon/viz/PulseStreamB2CSubscriptionTelemetryExecutiveDashboard/PulseStreamExecutiveDashboard)

## Executive Summary

- **Business Problem:** Product and Finance teams querying raw billing webhooks and raw clickstream tables frequently get conflicting Monthly Recurring Revenue (MRR), trial conversion, and retention numbers due to duplicate webhook retries, unlinked pre-signup anonymous events, late-arriving mobile telemetry, mid-cycle plan upgrades/downgrades, and partial refunds.
- **Solution:** An end-to-end, reproducible B2C subscription and product telemetry ELT warehouse built with **Python**, **DuckDB**, **dbt Core**, **Dockerized Apache Airflow**, and **GitHub Actions CI**. Raw messy data is validated on ingestion, modeled into a tested Kimball star schema (`staging → intermediate → marts` + SCD Type 2 snapshot + incremental event fact table), reconciled via custom SQL accounting tests, and exported to CSV/Parquet for executive BI.
- **Verified End-to-End Run Metrics (`seed=42`, 10,000-User 2025 Dataset):**
  - **188,460** raw rows ingested idempotently across 5 tables (`10,000` users, `7,583` subscriptions, `14,939` invoices, `155,934` telemetry events, `4` plans)
  - **84 / 84** `dbt build` checks passing (`WARN=0, ERROR=0`, `2.13s` locally) across both `--full-refresh` and incremental runs (`16` models, `1` SCD2 snapshot, `67` schema & singular SQL tests)
  - **$275,719.42** gross revenue reconciled to **$269,761.70** net revenue ($3,819.16 refunds, $2,138.56 chargebacks) with **$0.00** mart-to-staging discrepancy
  - **$889.35 → $36,185.44** monthly MRR progression across 2025 (NRR `91.6%–95.8%`, `3,320` paid subscribers / `49.1%` trial-to-paid conversion)
  - **6 / 6** serialized Dockerized Apache Airflow DAG tasks verified end-to-end (`state=success`) on a fresh Linux Docker volume

---

## Architecture

```mermaid
flowchart LR
    A[Python Synthetic Generator<br/>6 Injected Failure Modes] --> B[Idempotent DuckDB Loader<br/>raw.* schema]
    B --> C[dbt Core Staging<br/>Dedupe + Clean Views]
    C --> D[dbt SCD Type 2 Snapshot<br/>snap_user_subscriptions]
    D --> E[dbt Intermediate & Marts<br/>Kimball Star Schema + Incremental]
    E --> F[dbt Data & Financial Tests<br/>67 Automated Checks]
    F --> G[Read-Only BI Exporter<br/>CSV & Parquet Extracts]
    G --> H[Tableau Public<br/>Executive Dashboard]
    I[Dockerized Apache Airflow<br/>SequentialExecutor, max_active_runs=1] -. orchestrates .-> A
    J[GitHub Actions CI<br/>ruff + pytest + full & incremental dbt] -. gates PRs .-> F
```

---

## Tech Stack

- **Ingestion & Testing:** Python 3.12+, pandas, NumPy, PyArrow, pytest, Ruff
- **Warehouse & Modeling:** DuckDB, dbt Core (`dbt-duckdb`), Jinja macros, SCD Type 2 snapshots, incremental models
- **Orchestration & CI/CD:** Dockerized Apache Airflow 2.10.5 (isolated `/opt/airflow/dbt_venv`), GitHub Actions
- **BI & Presentation:** Tableau Public (fed via read-only CSV/Parquet mart extracts)

---

## Six Production Failure Modes Injected & Solved

Rather than using clean tutorial CSVs, `src/ingestion/generate_data.py` deterministically injects six production data bugs (verified present by `pytest` before dbt runs):

| Failure Mode | Observed Raw Count | Resolution & Guardrail |
| :--- | ---: | :--- |
| **Duplicate billing webhooks** | 574 invoices / 296 subscriptions | `ROW_NUMBER() ... ORDER BY ingested_at DESC` deduplication in `staging` + `unique` tests |
| **Pre-auth anonymous telemetry** | 19,883 events (`user_id IS NULL`) | 1:1 `device_id → user_id` stitching (`int_identity_stitching`) guarded by `event_id` uniqueness |
| **Plan upgrades / downgrades** | 459 mid-lifecycle state changes | Non-overlapping intervals (`int_subscription_months`) + dbt SCD Type 2 `snap_user_subscriptions` |
| **Late-arriving mobile events** | 6,760 events delayed 24–72 hrs | Incremental `fct_events` (`delete+insert`, `unique_key='event_id'`) with 3-day sliding lookback |
| **Partial refunds & chargebacks** | 490 negative invoice rows | Gross / refund / chargeback / net columns in `fct_invoices` + `assert_net_revenue_reconciles` |
| **Dirty tracking fields** | 3,102 platforms / 192 countries | Standardized mapping (`usa ` → `US`, `iOS ` → `ios`, nulls → `unknown`) + `accepted_values` tests |

---

## dbt Warehouse Layers & Custom Tests

| Layer | Materialization | Models / Assets |
| :--- | :--- | :--- |
| **`staging/`** | View | `stg_plan_catalog`, `stg_users`, `stg_subscriptions`, `stg_subscriptions_current`, `stg_invoices`, `stg_events` |
| **`intermediate/`** | View | `int_identity_stitching`, `int_user_sessions` (30-min timeout), `int_subscription_months` (UTC month-end MRR spine) |
| **`snapshots/`** | SCD Type 2 | `snap_user_subscriptions` (`strategy: timestamp`, `unique_key: subscription_id`) |
| **`marts/`** | Table / Incremental | `dim_date`, `dim_plans`, `dim_users`, `fct_events` *(incremental)*, `fct_invoices`, `mart_monthly_mrr_waterfall`, `mart_retention_cohorts` |
| **`tests/`** | Singular SQL | `assert_mrr_waterfall_balances`, `assert_net_revenue_reconciles`, `assert_no_future_event_timestamps` |

---

## Design Tradeoffs & Architecture Decision Records

Full architectural tradeoffs—including **DuckDB single-writer serialization**, **isolating dbt in `/opt/airflow/dbt_venv` inside Airflow**, **3-day incremental lookback mechanics**, **catching a PST-vs-UTC month-end MRR timezone bug**, and **dual-pass CI testing**—are documented in [docs/architecture_decisions.md](docs/architecture_decisions.md).

---

## Quickstart (Run Locally)

### Option 1: Local Python + DuckDB + dbt Core

```bash
# 1. Create virtual environment and install dependencies
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# macOS / Linux:      source .venv/bin/activate
pip install -e ".[dev]"

# 2. Lint and run Python unit/integration tests (9 tests)
ruff check src tests airflow/dags
pytest -v

# 3. Generate messy raw data and load DuckDB idempotently
python -m ingestion.pipeline

# 4. Run full-refresh dbt build, then verify incremental + SCD2 idempotency
dbt build --project-dir dbt_project --profiles-dir dbt_project --full-refresh
dbt build --project-dir dbt_project --profiles-dir dbt_project

# 5. Export curated marts to exports/csv/ and exports/parquet/
python -m ingestion.export_bi

# 6. (Optional) Browse interactive dbt documentation and lineage DAG
dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
dbt docs serve --project-dir dbt_project --profiles-dir dbt_project
```

### Option 2: Containerized Apache Airflow (Docker)

```bash
# Start single-container Airflow (UI at http://localhost:8080, login: admin / admin)
docker compose -f airflow/docker-compose.yml up --build -d

# Or execute the full 6-task DAG headlessly once
docker compose -f airflow/docker-compose.yml run --rm airflow \
  bash -c "airflow db migrate && airflow dags test subscription_elt_pipeline 2025-12-31"

# Tear down cleanly
docker compose -f airflow/docker-compose.yml down
```

---

## Executive Dashboard & Lineage

- **Live Interactive Dashboard (Tableau Public):** [PulseStream — B2C Subscription & Telemetry Executive Dashboard](https://public.tableau.com/app/profile/terrance.seddon/viz/PulseStreamB2CSubscriptionTelemetryExecutiveDashboard/PulseStreamExecutiveDashboard)
- **Tableau Build Spec:** [docs/tableau_dashboard_spec.md](docs/tableau_dashboard_spec.md)

### Executive Dashboard Preview (Tableau Public)

[![PulseStream Executive Dashboard](docs/assets/dashboard_preview.png)](https://public.tableau.com/app/profile/terrance.seddon/viz/PulseStreamB2CSubscriptionTelemetryExecutiveDashboard/PulseStreamExecutiveDashboard)

### dbt Core Lineage Graph (`raw → staging → intermediate / SCD2 → marts → tests`)

![dbt Core Lineage Graph](docs/assets/dbt_lineage.png)
