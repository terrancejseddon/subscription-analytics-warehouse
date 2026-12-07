WITH paid_subscription_ids AS (
    -- Exclude unpaid free trials by requiring at least one paid subscription invoice
    SELECT DISTINCT subscription_id
    FROM {{ ref('stg_invoices') }}
    WHERE invoice_type = 'subscription'
      AND amount_cents > 0
),

ordered_periods AS (
    SELECT
        s.subscription_id,
        s.user_id,
        s.plan_id,
        s.status,
        s.started_at,
        s.ended_at,
        s.updated_at,
        LAG(s.ended_at) OVER (
            PARTITION BY s.subscription_id
            ORDER BY
                COALESCE(s.ended_at, TIMESTAMPTZ '2099-12-31 00:00:00+00') ASC,
                s.updated_at ASC
        ) AS prev_period_end
    FROM {{ ref('stg_subscriptions') }} AS s
    INNER JOIN paid_subscription_ids AS p
        ON s.subscription_id = p.subscription_id
),

clean_periods AS (
    SELECT
        o.subscription_id,
        o.user_id,
        o.plan_id,
        p.monthly_mrr_usd,
        COALESCE(o.prev_period_end, o.started_at) AS period_start,
        COALESCE(o.ended_at, TIMESTAMPTZ '2099-12-31 00:00:00+00') AS period_end
    FROM ordered_periods AS o
    INNER JOIN {{ ref('stg_plan_catalog') }} AS p
        ON o.plan_id = p.plan_id
),

months AS (
    SELECT
        CAST(month_start AS DATE) AS month_start,
        -- Explicit UTC midnight so behavior is identical across local timezones and CI
        CAST(CAST(CAST(month_start + INTERVAL 1 MONTH AS DATE) AS VARCHAR) || ' 00:00:00+00' AS TIMESTAMPTZ)
            AS month_end_exclusive
    FROM GENERATE_SERIES(DATE '2025-01-01', DATE '2025-12-01', INTERVAL 1 MONTH) AS t(month_start)
),

active_user_months AS (
    SELECT
        c.user_id,
        m.month_start,
        -- Point-in-time month-end MRR convention: active at end of month
        SUM(c.monthly_mrr_usd) AS monthly_mrr_usd,
        MAX(c.plan_id) AS primary_plan_id,
        COUNT(DISTINCT c.subscription_id) AS active_subscription_count
    FROM clean_periods AS c
    INNER JOIN months AS m
        ON c.period_start < m.month_end_exclusive
       AND c.period_end >= m.month_end_exclusive
    GROUP BY c.user_id, m.month_start
)

SELECT
    MD5(CONCAT_WS('|', user_id, CAST(month_start AS VARCHAR))) AS user_month_key,
    user_id,
    month_start,
    primary_plan_id,
    CAST(monthly_mrr_usd AS DECIMAL(12, 2)) AS monthly_mrr_usd,
    active_subscription_count
FROM active_user_months
