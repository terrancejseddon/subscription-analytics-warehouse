WITH users AS (
    SELECT * FROM {{ ref('stg_users') }}
),

user_events_agg AS (
    SELECT
        resolved_user_id AS user_id,
        MIN(event_timestamp) AS first_seen_at,
        MAX(event_timestamp) AS last_seen_at,
        COUNT(*) AS total_events,
        COUNT(DISTINCT session_id) AS total_sessions,
        SUM(CASE WHEN is_pre_auth_stitched THEN 1 ELSE 0 END) AS pre_auth_event_count,
        BOOL_OR(event_name = 'trial_started') AS started_trial
    FROM {{ ref('int_user_sessions') }}
    GROUP BY resolved_user_id
),

user_latest_sub AS (
    SELECT
        user_id,
        plan_id AS current_plan_id,
        status AS current_subscription_status,
        started_at AS latest_subscription_started_at
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY user_id
                ORDER BY updated_at DESC, started_at DESC, subscription_id DESC
            ) AS rn
        FROM {{ ref('stg_subscriptions_current') }}
    )
    WHERE rn = 1
),

user_revenue AS (
    SELECT
        user_id,
        COUNT(*) FILTER (WHERE invoice_type = 'subscription' AND amount_cents > 0) AS paid_sub_invoices,
        SUM(amount_usd) AS lifetime_net_revenue_usd,
        MIN(invoice_date) FILTER (WHERE invoice_type = 'subscription' AND amount_cents > 0)
            AS first_paid_at
    FROM {{ ref('stg_invoices') }}
    GROUP BY user_id
)

SELECT
    u.user_id,
    u.device_id,
    u.created_at,
    CAST(u.created_at AT TIME ZONE 'UTC' AS DATE) AS signup_date_utc,
    CAST(DATE_TRUNC('month', u.created_at AT TIME ZONE 'UTC') AS DATE) AS signup_cohort_month,
    COALESCE(e.first_seen_at, u.created_at) AS first_seen_at,
    e.last_seen_at,
    u.acquisition_channel,
    u.country,
    COALESCE(e.started_trial, FALSE) AS started_trial,
    (COALESCE(r.paid_sub_invoices, 0) > 0) AS converted_to_paid,
    r.first_paid_at,
    s.current_plan_id,
    COALESCE(s.current_subscription_status, 'free') AS current_subscription_status,
    CAST(COALESCE(r.lifetime_net_revenue_usd, 0.00) AS DECIMAL(12, 2)) AS lifetime_net_revenue_usd,
    COALESCE(e.total_events, 0) AS total_events,
    COALESCE(e.total_sessions, 0) AS total_sessions,
    COALESCE(e.pre_auth_event_count, 0) AS pre_auth_event_count
FROM users AS u
LEFT JOIN user_events_agg AS e
    ON u.user_id = e.user_id
LEFT JOIN user_latest_sub AS s
    ON u.user_id = s.user_id
LEFT JOIN user_revenue AS r
    ON u.user_id = r.user_id
