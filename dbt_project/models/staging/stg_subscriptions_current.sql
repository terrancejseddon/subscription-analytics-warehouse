WITH ranked AS (
    SELECT
        subscription_id,
        user_id,
        plan_id,
        status,
        started_at,
        ended_at,
        updated_at,
        ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY subscription_id
            ORDER BY
                updated_at DESC,
                CASE WHEN ended_at IS NULL THEN 1 ELSE 0 END DESC,
                ended_at DESC NULLS FIRST,
                ingested_at DESC
        ) AS rn
    FROM {{ ref('stg_subscriptions') }}
)

SELECT
    subscription_id,
    user_id,
    plan_id,
    status,
    started_at,
    ended_at,
    updated_at,
    ingested_at
FROM ranked
WHERE rn = 1
