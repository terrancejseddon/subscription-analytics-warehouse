SELECT
    plan_id,
    plan_name,
    billing_interval,
    price_cents,
    price_usd,
    monthly_mrr_usd,
    is_active
FROM {{ ref('stg_plan_catalog') }}
