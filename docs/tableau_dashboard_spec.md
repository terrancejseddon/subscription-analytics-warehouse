# Tableau Public Executive Dashboard Build Spec

This guide maps the 6 curated CSV extracts in `exports/csv/` (generated via `python -m ingestion.export_bi` or the Airflow `export_bi_extracts` task) to a single 4-view executive dashboard in **Tableau Public**.

---

## 1. Data Sources to Connect (`exports/csv/`)

Add these CSVs cleanly as separate lightweight sources (avoids unnecessary cross-grain fan-out between monthly aggregates and user-level rows):

1. **Source A — MRR Waterfall:** `exports/csv/mart_monthly_mrr_waterfall.csv` (12 rows, 1 per month)
2. **Source B — Cohort Retention:** `exports/csv/mart_retention_cohorts.csv` (12 rows, 1 per signup cohort month)
3. **Source C — User Funnel & Plan Mix:** `exports/csv/dim_users.csv` (10,000 rows) joined left-outer to `exports/csv/dim_plans.csv` on `current_plan_id = plan_id`
4. **Source D — Revenue Reconciliation *(optional tooltip/KPI card)*:** `exports/csv/fct_invoices.csv` (14,365 rows)

---

## 2. Dashboard Layout (16:9 Desktop — `1366 × 768` or `1400 × 850`)

### View 1: Executive KPI Header Strip (Top Row — 4 Ban Cards)
- **Ending MRR (Dec 2025):** `mart_monthly_mrr_waterfall.ending_mrr_usd` filtered to latest `month_start` → **$36,185**
- **Dec Net Revenue Retention (NRR):** `mart_monthly_mrr_waterfall.nrr_pct` filtered to latest `month_start` → **95.8%**
- **Trial-to-Paid Conversion:** Calculated field on `dim_users`:
  ```text
  SUM(INT([converted_to_paid])) / SUM(INT([started_trial]))
  ```
  → **49.1%** *(3,320 paid / 6,767 trials)*
- **2025 Net Revenue Collected:** `SUM([net_revenue_usd])` on `fct_invoices` → **$269,762** *(subtitle: $275.7K Gross − $3.8K Refunds − $2.1K Chargebacks)*

### View 2: Monthly MRR Movement & Ending MRR Trend (Mid-Left — Combo / Stacked Bar)
- **Source:** `mart_monthly_mrr_waterfall.csv`
- **Columns:** `MONTH(month_start)` (continuous or discrete `Jan–Dec 2025`)
- **Rows (Dual Axis):**
  - **Bars (Stacked MRR Movements):** Positive bars for `new_mrr_usd` (blue), `expansion_mrr_usd` (teal), `reactivation_mrr_usd` (light green); negative calculated fields `- [contraction_mrr_usd]` (amber) and `- [churned_mrr_usd]` (coral/red).
  - **Line (Secondary Axis):** `ending_mrr_usd` (dark navy) showing growth from **$889** (Jan) to **$36,185** (Dec).
- **Title (Takeaway-First):** *"MRR Grew 40× Across 2025 to $36.2K; Expansion Offset ~28% of Monthly Churn by Q4"*

### View 3: Right-Censored Retention Cohort Heatmap (Mid-Right — Highlight Table)
- **Source:** `mart_retention_cohorts.csv`
- **Rows:** `DATETRUNC('month', [cohort_month])` formatted `YYYY-MM` + `cohort_size`
- **Columns:** `Measure Names` filtered to:
  - `d1_retention_pct`, `d7_retention_pct`, `d30_retention_pct`, `d90_retention_pct`, `m1_paid_retention_pct`, `m3_paid_retention_pct`, `m6_paid_retention_pct`, `ltv_90d_usd`
- **Mark Type:** Square (Highlight Table), Color = `Measure Values` (single-hue blue sequential palette; leave `NULL` right-censored cells blank/light gray — **do not** format NULLs as `0%`).
- **Title (Takeaway-First):** *"Paid Retention Holds at ~81% (M3) and ~65% (M6); Incomplete Windows Right-Censored"*

### View 4: Acquisition Channel Conversion & LTV Performance (Bottom Full-Width — Horizontal Bar / Dot Plot)
- **Source:** `dim_users.csv` + `dim_plans.csv`
- **Rows:** `acquisition_channel` sorted descending by Trial-to-Paid Conversion % (`referral`, `organic`, `partner`, `paid_search`, `paid_social`)
- **Columns:**
  - Bar 1: `Trial-to-Paid Conversion %` (`SUM(INT([converted_to_paid])) / SUM(INT([started_trial]))`)
  - Bar 2: `Avg Lifetime Net Revenue per User` (`AVG([lifetime_net_revenue_usd])`)
- **Interactive Filter:** Add `country` and `current_subscription_status` filters to the dashboard so reviewers can slice channel performance interactively.
- **Title (Takeaway-First):** *"Referral & Organic Channels Outperform Paid Social on Both Conversion and Lifetime Value"*

---

## 3. Publishing & Screenshot Checklist (Step 5B)

1. Publish workbook to **Tableau Public** (e.g., `PulseStream — B2C Subscription & Telemetry Executive Dashboard`).
2. Save a clean full-dashboard PNG export to `docs/assets/dashboard_preview.png`.
3. Capture a clean screenshot of your `dbt docs serve` lineage graph (`raw → staging → intermediate / snap_user_subscriptions → marts`) and save it to `docs/assets/dbt_lineage.png`.
4. Share your live Tableau Public URL so we can embed it into `README.md` and `TerrancejSeddon.github.io/projects/subscription-analytics-warehouse.qmd`.
