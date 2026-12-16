# Architecture Decision Records (ADRs)

This document captures the core engineering tradeoffs made in `subscription-analytics-warehouse`, why each option was chosen, and how the design evolves in multi-tenant enterprise production.

---

## ADR-001: Embedded DuckDB Warehouse & Single-Writer Serialization

- **Context:** The project needed an analytical SQL warehouse supporting modern window functions, `DATE_TRUNC`, `GENERATE_SERIES`, Parquet/CSV native exports, and fast CI validation without requiring cloud billing or credentials for reviewers cloning the repo.
- **Decision:** Use **DuckDB** (`dbt-duckdb`) as the warehouse engine, with strict single-writer serialization (`SequentialExecutor`, `max_active_runs=1`, and a Linux-native named Docker volume `duckdb_data`).
- **Tradeoffs:**
  - *Pros:* Zero cloud cost; full 10k-user ingestion + 84 dbt checks complete in ~3 seconds locally and ~45 seconds on GitHub Actions; standard ANSI/PostgreSQL-compatible SQL.
  - *Cons:* DuckDB allows only one writer process at a time, and bind-mounting `.duckdb` files across Windows NTFS → Linux Docker containers can trigger file-locking issues.
- **Production Migration Path:** Because transformation logic lives cleanly in standard dbt SQL (`dbt_project/`), migrating to **Snowflake, Amazon Redshift, BigQuery, or Databricks** for concurrent multi-team workloads requires swapping only the dbt adapter in `profiles.yml` and minor dialect tweaks (e.g., calendar spine syntax).

---

## ADR-002: Lean Single-Container Airflow + Isolated `/opt/airflow/dbt_venv`

- **Context:** Standard Airflow Docker tutorials spin up 6–7 containers (PostgreSQL, Redis, Webserver, Scheduler, Worker, Triggerer, Init) consuming 4–8 GB RAM, and installing `dbt-core 1.12` directly into `apache/airflow:2.10.5`'s global site-packages causes dependency conflicts on `click`, `pydantic`, and `opentelemetry`.
- **Decision:** Run a single lightweight Airflow 2.10.5 container (`airflow standalone` + `SequentialExecutor`), isolate `dbt-core`, `dbt-duckdb`, and `src/ingestion` inside a dedicated virtualenv (`/opt/airflow/dbt_venv`), and redirect container dbt build artifacts to `/tmp/dbt_target` and `/tmp/dbt_logs`.
- **Tradeoffs:**
  - *Pros:* Boots in ~30–45 seconds under 1 GB RAM; zero Python package conflicts; physically enforces DuckDB single-writer safety; prevents Linux container builds from polluting host-mounted `dbt_project/` folders.
  - *Cons:* Not suitable for parallel high-concurrency DAG execution; in production, swap to `LocalExecutor`/`KubernetesExecutor` with PostgreSQL metadata DB and `KubernetesPodOperator` per workload.
- **Task Ordering:** Splitting `dbt_run_staging >> dbt_snapshot >> dbt_run_downstream >> dbt_test >> export_bi_extracts` ensures `stg_subscriptions_current` exists on a fresh volume before `dbt snapshot`, gives granular task-level retry in the Airflow UI, and gates BI exports behind all 67 data quality tests.

---

## ADR-003: Incremental `delete+insert` with 3-Day Sliding Lookback on `fct_events`

- **Context:** Event telemetry (`155,934` rows) is the fastest-growing table and includes `6,760` mobile events buffered offline for 24–72 hours after `event_timestamp`.
- **Decision:** Materialize `fct_events` as a dbt incremental model (`incremental_strategy='delete+insert'`, `unique_key='event_id'`) using a **3-day sliding lookback window** (`event_timestamp >= (SELECT MAX(event_timestamp) - INTERVAL 3 DAY FROM {{ this }})`).
- **Tradeoffs:**
  - *Pros:* Captures late-arriving mobile telemetry safely without full-table rebuilds or duplicate rows (verified exact `155,934` rows across full-refresh and incremental runs).
  - *Cons:* Events delayed beyond 72 hours require a periodic full-refresh or wider backfill window; for extreme latency tails in production, partition by `ingested_at` watermark combined with a `MERGE` on `event_id`.

---

## ADR-004: Explicit UTC Normalization & Right-Censored Rolling Retention Cohorts

- **Context:** Two subtle analytical bugs surfaced during local verification:
  1. Casting bare `DATE` values to `TIMESTAMPTZ` in DuckDB inherits the host OS timezone (`PST = UTC-8`), shifting `2026-01-01` midnight by 8 hours and silently dropping open December subscriptions from MRR.
  2. Comparing uneven activity brackets (a 1-day `D7` window vs. a 13-day `D90` window) caused `D90` retention to appear higher than `D7`.
- **Decision:**
  1. Normalize every `TIMESTAMPTZ` explicitly via `AT TIME ZONE 'UTC'` before truncating to day/month, and use explicit `+00` UTC midnight bounds for monthly MRR snapshots.
  2. Define activity retention in `mart_retention_cohorts` as monotonic **rolling N-day retention** (`event_date_utc - signup_date_utc >= N`), and explicitly **right-censor** immature cohort windows past `MAX(event_date_utc)` as `NULL` rather than `0.0%`.
- **Tradeoffs:** Guarantees identical numbers across Windows PST laptops, Linux Docker containers, and UTC GitHub Actions runners, and prevents incomplete cohorts from distorting executive averages in BI.

---

## ADR-005: Financial Reconciliation Singular Tests & Dual-Pass CI

- **Context:** Generic schema tests (`unique`, `not_null`, `relationships`) catch structural bugs, not financial drift. Additionally, running `dbt build` only once in CI leaves `{% if is_incremental() %}` SQL branches untested.
- **Decision:**
  1. Add three custom singular SQL tests enforcing accounting & telemetry invariants (`assert_mrr_waterfall_balances.sql` within $0.01/month, `assert_net_revenue_reconciles.sql` matching `fct_invoices` to `stg_invoices`, and `assert_no_future_event_timestamps.sql`).
  2. Configure `.github/workflows/ci.yml` to run `ruff`, `pytest`, 2k-user ingestion, a **`--full-refresh` `dbt build`**, a **second incremental `dbt build`**, and a read-only `export_bi` smoke test on every PR and push to `main`.
- **Tradeoffs:** Adds ~5 seconds to CI runtime in exchange for catching incremental SQL compilation bugs, SCD2 snapshot regressions, and revenue drift automatically before merge.
