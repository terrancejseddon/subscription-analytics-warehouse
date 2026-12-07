WITH src AS (
    SELECT * FROM {{ source('raw', 'events') }}
)

SELECT
    event_id,
    device_id,
    user_id,
    LOWER(TRIM(event_name)) AS event_name,
    CASE
        WHEN platform IS NULL OR TRIM(platform) = '' THEN 'unknown'
        WHEN LOWER(TRIM(platform)) IN ('ios', 'android', 'web') THEN LOWER(TRIM(platform))
        ELSE 'unknown'
    END AS platform,
    CAST(event_timestamp AS TIMESTAMPTZ) AS event_timestamp,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
    DATE_DIFF('minute', CAST(event_timestamp AS TIMESTAMPTZ), CAST(ingested_at AS TIMESTAMPTZ)) / 60.0
        AS ingestion_lag_hours
FROM src
