WITH events AS (
    SELECT * FROM {{ ref('stg_events') }}
),

device_user_map AS (
    -- Map each device_id to its canonical registered user_id (earliest signup wins if shared)
    SELECT
        device_id,
        user_id AS mapped_user_id
    FROM (
        SELECT
            device_id,
            user_id,
            ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY created_at ASC, user_id ASC) AS rn
        FROM {{ ref('stg_users') }}
    )
    WHERE rn = 1
)

SELECT
    e.event_id,
    e.device_id,
    e.user_id AS raw_user_id,
    COALESCE(e.user_id, m.mapped_user_id) AS resolved_user_id,
    (e.user_id IS NULL AND m.mapped_user_id IS NOT NULL) AS is_pre_auth_stitched,
    e.event_name,
    e.platform,
    e.event_timestamp,
    e.ingested_at,
    e.ingestion_lag_hours
FROM events AS e
LEFT JOIN device_user_map AS m
    ON e.device_id = m.device_id
