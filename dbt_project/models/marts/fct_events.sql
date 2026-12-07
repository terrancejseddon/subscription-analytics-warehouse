{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='event_id'
    )
}}

WITH sessions AS (
    SELECT * FROM {{ ref('int_user_sessions') }}
    {% if is_incremental() %}
        -- 3-day sliding lookback window safely captures late-arriving mobile telemetry (up to 72h lag)
        WHERE event_timestamp >= (
            SELECT MAX(event_timestamp) - INTERVAL 3 DAY FROM {{ this }}
        )
    {% endif %}
)

SELECT
    event_id,
    resolved_user_id AS user_id,
    device_id,
    session_id,
    user_session_number,
    session_event_seq,
    is_pre_auth_stitched,
    event_name,
    platform,
    event_timestamp,
    CAST(event_timestamp AT TIME ZONE 'UTC' AS DATE) AS event_date_utc,
    ingested_at,
    ingestion_lag_hours
FROM sessions
