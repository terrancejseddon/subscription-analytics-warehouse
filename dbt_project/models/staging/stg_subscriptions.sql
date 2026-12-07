WITH ranked AS (
    SELECT
        subscription_id,
        user_id,
        plan_id,
        LOWER(TRIM(status)) AS status,
        CAST(started_at AS TIMESTAMPTZ) AS started_at,
        CAST(ended_at AS TIMESTAMPTZ) AS ended_at,
        CAST(updated_at AS TIMESTAMPTZ) AS updated_at,
        CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY subscription_id, plan_id, LOWER(TRIM(status)), updated_at
            ORDER BY ingested_at DESC
        ) AS rn
    FROM {{ source('raw', 'subscriptions') }}
)

SELECT
    MD5(
        CONCAT_WS('|', subscription_id, plan_id, status, CAST(updated_at AS VARCHAR))
    ) AS subscription_state_key,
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
