-- Custom singular SQL test: fails if any month's MRR waterfall does not balance within $0.01
SELECT
    month_start,
    starting_mrr_usd,
    new_mrr_usd,
    expansion_mrr_usd,
    reactivation_mrr_usd,
    contraction_mrr_usd,
    churned_mrr_usd,
    ending_mrr_usd,
    (
        starting_mrr_usd
        + new_mrr_usd
        + expansion_mrr_usd
        + reactivation_mrr_usd
        - contraction_mrr_usd
        - churned_mrr_usd
    ) AS calculated_ending_mrr_usd
FROM {{ ref('mart_monthly_mrr_waterfall') }}
WHERE ABS(
    (
        starting_mrr_usd
        + new_mrr_usd
        + expansion_mrr_usd
        + reactivation_mrr_usd
        - contraction_mrr_usd
        - churned_mrr_usd
    ) - ending_mrr_usd
) > 0.01
