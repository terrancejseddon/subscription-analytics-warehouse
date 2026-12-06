WITH ranked AS (
    SELECT
        invoice_id,
        subscription_id,
        user_id,
        LOWER(TRIM(invoice_type)) AS invoice_type,
        CAST(amount_cents AS INTEGER) AS amount_cents,
        UPPER(TRIM(currency)) AS currency,
        CAST(invoice_date AS TIMESTAMPTZ) AS invoice_date,
        CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY invoice_id
            ORDER BY ingested_at DESC
        ) AS rn
    FROM {{ source('raw', 'invoices') }}
)

SELECT
    invoice_id,
    subscription_id,
    user_id,
    invoice_type,
    amount_cents,
    {{ cents_to_dollars('amount_cents') }} AS amount_usd,
    currency,
    invoice_date,
    ingested_at
FROM ranked
WHERE rn = 1
