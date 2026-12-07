WITH sub_months AS (
    SELECT
        user_id,
        month_start,
        monthly_mrr_usd
    FROM {{ ref('int_subscription_months') }}
),

months AS (
    SELECT CAST(month_start AS DATE) AS month_start
    FROM GENERATE_SERIES(DATE '2025-01-01', DATE '2025-12-01', INTERVAL 1 MONTH) AS t(month_start)
),

user_first_paid AS (
    SELECT
        user_id,
        MIN(month_start) AS first_paid_month
    FROM sub_months
    GROUP BY user_id
),

-- Dense spine from each paid user's first paid month through Dec 2025
user_month_spine AS (
    SELECT
        u.user_id,
        u.first_paid_month,
        m.month_start,
        CAST(COALESCE(s.monthly_mrr_usd, 0.00) AS DECIMAL(12, 2)) AS mrr_usd
    FROM user_first_paid AS u
    INNER JOIN months AS m
        ON m.month_start >= u.first_paid_month
    LEFT JOIN sub_months AS s
        ON u.user_id = s.user_id
       AND m.month_start = s.month_start
),

with_prev AS (
    SELECT
        user_id,
        first_paid_month,
        month_start,
        mrr_usd,
        CAST(
            COALESCE(
                LAG(mrr_usd) OVER (PARTITION BY user_id ORDER BY month_start ASC),
                0.00
            ) AS DECIMAL(12, 2)
        ) AS prev_mrr_usd
    FROM user_month_spine
),

classified AS (
    SELECT
        month_start,
        prev_mrr_usd AS starting_mrr_usd,
        mrr_usd AS ending_mrr_usd,
        CASE
            WHEN prev_mrr_usd = 0 AND mrr_usd > 0 AND month_start = first_paid_month
                THEN mrr_usd
            ELSE 0.00
        END AS new_mrr_usd,
        CASE
            WHEN prev_mrr_usd = 0 AND mrr_usd > 0 AND month_start > first_paid_month
                THEN mrr_usd
            ELSE 0.00
        END AS reactivation_mrr_usd,
        CASE
            WHEN prev_mrr_usd > 0 AND mrr_usd > prev_mrr_usd
                THEN mrr_usd - prev_mrr_usd
            ELSE 0.00
        END AS expansion_mrr_usd,
        CASE
            WHEN prev_mrr_usd > 0 AND mrr_usd > 0 AND mrr_usd < prev_mrr_usd
                THEN prev_mrr_usd - mrr_usd
            ELSE 0.00
        END AS contraction_mrr_usd,
        CASE
            WHEN prev_mrr_usd > 0 AND mrr_usd = 0
                THEN prev_mrr_usd
            ELSE 0.00
        END AS churned_mrr_usd,
        CASE WHEN mrr_usd > 0 THEN 1 ELSE 0 END AS is_active_paid
    FROM with_prev
),

monthly_agg AS (
    SELECT
        month_start,
        SUM(is_active_paid) AS active_paid_users,
        CAST(SUM(starting_mrr_usd) AS DECIMAL(12, 2)) AS starting_mrr_usd,
        CAST(SUM(new_mrr_usd) AS DECIMAL(12, 2)) AS new_mrr_usd,
        CAST(SUM(expansion_mrr_usd) AS DECIMAL(12, 2)) AS expansion_mrr_usd,
        CAST(SUM(reactivation_mrr_usd) AS DECIMAL(12, 2)) AS reactivation_mrr_usd,
        CAST(SUM(contraction_mrr_usd) AS DECIMAL(12, 2)) AS contraction_mrr_usd,
        CAST(SUM(churned_mrr_usd) AS DECIMAL(12, 2)) AS churned_mrr_usd,
        CAST(SUM(ending_mrr_usd) AS DECIMAL(12, 2)) AS ending_mrr_usd
    FROM classified
    GROUP BY month_start
)

SELECT
    month_start,
    active_paid_users,
    starting_mrr_usd,
    new_mrr_usd,
    expansion_mrr_usd,
    reactivation_mrr_usd,
    contraction_mrr_usd,
    churned_mrr_usd,
    ending_mrr_usd,
    CAST(ending_mrr_usd - starting_mrr_usd AS DECIMAL(12, 2)) AS net_new_mrr_usd,
    CASE
        WHEN starting_mrr_usd = 0 THEN NULL
        ELSE ROUND(
            {{ safe_divide(
                'starting_mrr_usd + expansion_mrr_usd - contraction_mrr_usd - churned_mrr_usd',
                'starting_mrr_usd'
            ) }} * 100.0,
            2
        )
    END AS nrr_pct
FROM monthly_agg
ORDER BY month_start
