WITH src AS (
    SELECT * FROM {{ source('raw', 'users') }}
)

SELECT
    user_id,
    device_id,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    LOWER(TRIM(acquisition_channel)) AS acquisition_channel,
    CASE
        WHEN country IS NULL OR TRIM(country) = '' THEN 'UNKNOWN'
        WHEN UPPER(TRIM(country)) IN ('US', 'USA') THEN 'US'
        WHEN UPPER(TRIM(country)) IN ('GB', 'UK', 'U.K.') THEN 'GB'
        WHEN UPPER(TRIM(country)) IN ('CA', 'DE', 'AU', 'FR') THEN UPPER(TRIM(country))
        ELSE 'UNKNOWN'
    END AS country,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
FROM src
