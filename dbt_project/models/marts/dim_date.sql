WITH spine AS (
    SELECT CAST(date_day AS DATE) AS date_day
    FROM GENERATE_SERIES(DATE '2025-01-01', DATE '2025-12-31', INTERVAL 1 DAY) AS t(date_day)
)

SELECT
    date_day,
    CAST(DATE_TRUNC('week', date_day) AS DATE) AS week_start,
    CAST(DATE_TRUNC('month', date_day) AS DATE) AS month_start,
    EXTRACT(YEAR FROM date_day)::INTEGER AS calendar_year,
    EXTRACT(QUARTER FROM date_day)::INTEGER AS calendar_quarter,
    EXTRACT(MONTH FROM date_day)::INTEGER AS calendar_month,
    STRFTIME(date_day, '%Y-%m') AS year_month,
    EXTRACT(ISODOW FROM date_day)::INTEGER AS iso_day_of_week,
    (EXTRACT(ISODOW FROM date_day) IN (6, 7)) AS is_weekend
FROM spine
ORDER BY date_day
