-- Custom singular SQL test: fails if any event has an event_timestamp after its ingested_at (clock skew)
SELECT
    event_id,
    user_id,
    event_timestamp,
    ingested_at
FROM {{ ref('fct_events') }}
WHERE event_timestamp > ingested_at
