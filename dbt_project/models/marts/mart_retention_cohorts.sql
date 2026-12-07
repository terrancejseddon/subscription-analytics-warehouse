WITH observation_bounds AS (
    SELECT
        MAX(event_date_utc) AS max_obs_date,
        CAST(DATE_TRUNC('month', MAX(event_date_utc)) AS DATE) AS max_obs_month
    FROM {{ ref('fct_events') }}
),

users AS (
    SELECT
        user_id,
        signup_date_utc,
        signup_cohort_month,
        converted_to_paid
    FROM {{ ref('dim_users') }}
),

-- Rolling N-day retention (active on or after Day N post-signup — monotonic by definition)
user_activity AS (
    SELECT
        u.user_id,
        BOOL_OR(DATE_DIFF('day', u.signup_date_utc, e.event_date_utc) >= 1) AS active_d1,
        BOOL_OR(DATE_DIFF('day', u.signup_date_utc, e.event_date_utc) >= 7) AS active_d7,
        BOOL_OR(DATE_DIFF('day', u.signup_date_utc, e.event_date_utc) >= 30) AS active_d30,
        BOOL_OR(DATE_DIFF('day', u.signup_date_utc, e.event_date_utc) >= 90) AS active_d90
    FROM users AS u
    INNER JOIN {{ ref('fct_events') }} AS e
        ON u.user_id = e.user_id
       AND e.event_date_utc >= u.signup_date_utc
    GROUP BY u.user_id
),

-- Paid subscription retention at Month +1, +3, +6 relative to signup cohort month
user_paid_months AS (
    SELECT
        u.user_id,
        BOOL_OR(DATE_DIFF('month', u.signup_cohort_month, sm.month_start) = 1) AS paid_m1,
        BOOL_OR(DATE_DIFF('month', u.signup_cohort_month, sm.month_start) = 3) AS paid_m3,
        BOOL_OR(DATE_DIFF('month', u.signup_cohort_month, sm.month_start) = 6) AS paid_m6
    FROM users AS u
    INNER JOIN {{ ref('int_subscription_months') }} AS sm
        ON u.user_id = sm.user_id
    GROUP BY u.user_id
),

-- Cumulative 90-day net revenue per user
user_ltv_90d AS (
    SELECT
        u.user_id,
        SUM(i.net_revenue_usd) AS net_rev_90d_usd
    FROM users AS u
    INNER JOIN {{ ref('fct_invoices') }} AS i
        ON u.user_id = i.user_id
       AND DATE_DIFF('day', u.signup_date_utc, i.invoice_date_utc) BETWEEN 0 AND 90
    GROUP BY u.user_id
),

cohort_agg AS (
    SELECT
        u.signup_cohort_month AS cohort_month,
        COUNT(*) AS cohort_size,
        SUM(CASE WHEN u.converted_to_paid THEN 1 ELSE 0 END) AS paid_converters,
        SUM(CASE WHEN COALESCE(a.active_d1, FALSE) THEN 1 ELSE 0 END) AS d1_active,
        SUM(CASE WHEN COALESCE(a.active_d7, FALSE) THEN 1 ELSE 0 END) AS d7_active,
        SUM(CASE WHEN COALESCE(a.active_d30, FALSE) THEN 1 ELSE 0 END) AS d30_active,
        SUM(CASE WHEN COALESCE(a.active_d90, FALSE) THEN 1 ELSE 0 END) AS d90_active,
        SUM(CASE WHEN COALESCE(p.paid_m1, FALSE) THEN 1 ELSE 0 END) AS m1_paid,
        SUM(CASE WHEN COALESCE(p.paid_m3, FALSE) THEN 1 ELSE 0 END) AS m3_paid,
        SUM(CASE WHEN COALESCE(p.paid_m6, FALSE) THEN 1 ELSE 0 END) AS m6_paid,
        SUM(COALESCE(l.net_rev_90d_usd, 0.00)) AS total_90d_rev_usd,
        MAX(u.signup_date_utc) AS max_cohort_signup_date
    FROM users AS u
    LEFT JOIN user_activity AS a ON u.user_id = a.user_id
    LEFT JOIN user_paid_months AS p ON u.user_id = p.user_id
    LEFT JOIN user_ltv_90d AS l ON u.user_id = l.user_id
    GROUP BY u.signup_cohort_month
)

SELECT
    c.cohort_month,
    c.cohort_size,
    c.paid_converters,
    ROUND({{ safe_divide('c.paid_converters', 'c.cohort_size') }} * 100.0, 2)
        AS paid_conversion_pct,
    -- Right-censor incomplete windows as NULL rather than misleading 0.0%
    CASE
        WHEN c.max_cohort_signup_date + INTERVAL 1 DAY <= b.max_obs_date
            THEN ROUND({{ safe_divide('c.d1_active', 'c.cohort_size') }} * 100.0, 2)
        ELSE NULL
    END AS d1_retention_pct,
    CASE
        WHEN c.max_cohort_signup_date + INTERVAL 7 DAY <= b.max_obs_date
            THEN ROUND({{ safe_divide('c.d7_active', 'c.cohort_size') }} * 100.0, 2)
        ELSE NULL
    END AS d7_retention_pct,
    CASE
        WHEN c.max_cohort_signup_date + INTERVAL 30 DAY <= b.max_obs_date
            THEN ROUND({{ safe_divide('c.d30_active', 'c.cohort_size') }} * 100.0, 2)
        ELSE NULL
    END AS d30_retention_pct,
    CASE
        WHEN c.max_cohort_signup_date + INTERVAL 90 DAY <= b.max_obs_date
            THEN ROUND({{ safe_divide('c.d90_active', 'c.cohort_size') }} * 100.0, 2)
        ELSE NULL
    END AS d90_retention_pct,
    CASE
        WHEN CAST(c.cohort_month + INTERVAL 1 MONTH AS DATE) <= b.max_obs_month
            THEN ROUND({{ safe_divide('c.m1_paid', 'c.paid_converters') }} * 100.0, 2)
        ELSE NULL
    END AS m1_paid_retention_pct,
    CASE
        WHEN CAST(c.cohort_month + INTERVAL 3 MONTH AS DATE) <= b.max_obs_month
            THEN ROUND({{ safe_divide('c.m3_paid', 'c.paid_converters') }} * 100.0, 2)
        ELSE NULL
    END AS m3_paid_retention_pct,
    CASE
        WHEN CAST(c.cohort_month + INTERVAL 6 MONTH AS DATE) <= b.max_obs_month
            THEN ROUND({{ safe_divide('c.m6_paid', 'c.paid_converters') }} * 100.0, 2)
        ELSE NULL
    END AS m6_paid_retention_pct,
    CASE
        WHEN c.max_cohort_signup_date + INTERVAL 90 DAY <= b.max_obs_date
            THEN CAST(ROUND({{ safe_divide('c.total_90d_rev_usd', 'c.cohort_size') }}, 2) AS DECIMAL(12, 2))
        ELSE NULL
    END AS ltv_90d_usd
FROM cohort_agg AS c
CROSS JOIN observation_bounds AS b
ORDER BY c.cohort_month
