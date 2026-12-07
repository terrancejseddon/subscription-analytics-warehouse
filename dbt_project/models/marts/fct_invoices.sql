WITH invoices AS (
    SELECT * FROM {{ ref('stg_invoices') }}
)

SELECT
    invoice_id,
    subscription_id,
    user_id,
    invoice_type,
    currency,
    invoice_date,
    CAST(invoice_date AT TIME ZONE 'UTC' AS DATE) AS invoice_date_utc,
    CAST(DATE_TRUNC('month', invoice_date AT TIME ZONE 'UTC') AS DATE) AS invoice_month,
    CAST(CASE WHEN amount_cents > 0 THEN amount_usd ELSE 0.00 END AS DECIMAL(12, 2))
        AS gross_revenue_usd,
    CAST(CASE WHEN invoice_type = 'refund' THEN ABS(amount_usd) ELSE 0.00 END AS DECIMAL(12, 2))
        AS refund_usd,
    CAST(CASE WHEN invoice_type = 'chargeback' THEN ABS(amount_usd) ELSE 0.00 END AS DECIMAL(12, 2))
        AS chargeback_usd,
    CAST(amount_usd AS DECIMAL(12, 2)) AS net_revenue_usd,
    ingested_at
FROM invoices
