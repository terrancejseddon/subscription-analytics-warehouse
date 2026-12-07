-- Custom singular SQL test: fails if total net revenue in fct_invoices deviates from deduplicated stg_invoices
WITH mart_total AS (
    SELECT COALESCE(SUM(net_revenue_usd), 0.00) AS mart_net_usd
    FROM {{ ref('fct_invoices') }}
),

stg_total AS (
    SELECT COALESCE(SUM(amount_usd), 0.00) AS stg_net_usd
    FROM {{ ref('stg_invoices') }}
)

SELECT
    m.mart_net_usd,
    s.stg_net_usd,
    ABS(m.mart_net_usd - s.stg_net_usd) AS discrepancy_usd
FROM mart_total AS m
CROSS JOIN stg_total AS s
WHERE ABS(m.mart_net_usd - s.stg_net_usd) > 0.01
