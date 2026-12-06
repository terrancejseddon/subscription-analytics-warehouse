WITH src AS (
    SELECT * FROM {{ source('raw', 'plan_catalog') }}
)

SELECT
    plan_id,
    plan_name,
    LOWER(TRIM(billing_interval)) AS billing_interval,
    CAST(price_cents AS INTEGER) AS price_cents,
    {{ cents_to_dollars('price_cents') }} AS price_usd,
    CASE
        WHEN LOWER(TRIM(billing_interval)) = 'monthly' THEN {{ cents_to_dollars('price_cents') }}
        WHEN LOWER(TRIM(billing_interval)) = 'annual' THEN CAST(ROUND(CAST(price_cents AS DOUBLE) / 1200.0, 2) AS DECIMAL(12, 2))
        ELSE CAST(0.00 AS DECIMAL(12, 2))
    END AS monthly_mrr_usd,
    CAST(is_active AS BOOLEAN) AS is_active
FROM src
