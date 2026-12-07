WITH stitched AS (
    SELECT * FROM {{ ref('int_identity_stitching') }}
),

with_gaps AS (
    SELECT
        *,
        LAG(event_timestamp) OVER (
            PARTITION BY resolved_user_id
            ORDER BY event_timestamp ASC, event_id ASC
        ) AS prev_event_timestamp
    FROM stitched
),

session_flags AS (
    SELECT
        *,
        CASE
            WHEN prev_event_timestamp IS NULL THEN 1
            WHEN DATE_DIFF('minute', prev_event_timestamp, event_timestamp) > 30 THEN 1
            ELSE 0
        END AS is_new_session
    FROM with_gaps
),

session_numbers AS (
    SELECT
        *,
        SUM(is_new_session) OVER (
            PARTITION BY resolved_user_id
            ORDER BY event_timestamp ASC, event_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS user_session_number
    FROM session_flags
)

SELECT
    event_id,
    device_id,
    raw_user_id,
    resolved_user_id,
    is_pre_auth_stitched,
    MD5(CONCAT_WS('|', resolved_user_id, CAST(user_session_number AS VARCHAR))) AS session_id,
    user_session_number,
    ROW_NUMBER() OVER (
        PARTITION BY resolved_user_id, user_session_number
        ORDER BY event_timestamp ASC, event_id ASC
    ) AS session_event_seq,
    event_name,
    platform,
    event_timestamp,
    ingested_at,
    ingestion_lag_hours
FROM session_numbers
