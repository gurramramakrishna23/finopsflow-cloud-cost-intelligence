-- Verifies unified FOCUS fact costs reconcile exactly against raw staging totals.
WITH raw_totals AS (
    SELECT
        COALESCE(SUM(raw_billed), 0.0) AS raw_billed_cost,
        COALESCE(SUM(raw_effective), 0.0) AS raw_effective_cost
    FROM (
        SELECT
            CAST("lineItem/UnblendedCost" AS DOUBLE) AS raw_billed,
            CAST(COALESCE("lineItem/BlendedCost", "lineItem/UnblendedCost") AS DOUBLE) AS raw_effective
        FROM {{ source('raw_finops', 'aws_cur_raw') }}
        UNION ALL
        SELECT
            CAST("CostInBillingCurrency" AS DOUBLE) AS raw_billed,
            CAST("CostInBillingCurrency" AS DOUBLE) AS raw_effective
        FROM {{ source('raw_finops', 'azure_billing_raw') }}
    )
),
focus_totals AS (
    SELECT
        COALESCE(SUM(billed_cost), 0.0) AS focus_billed_cost,
        COALESCE(SUM(effective_cost), 0.0) AS focus_effective_cost
    FROM {{ ref('fct_focus_cost_and_usage') }}
)
SELECT
    raw_totals.raw_billed_cost,
    focus_totals.focus_billed_cost,
    raw_totals.raw_effective_cost,
    focus_totals.focus_effective_cost
FROM raw_totals
CROSS JOIN focus_totals
WHERE ABS(focus_totals.focus_billed_cost - raw_totals.raw_billed_cost) > 0.01
   OR ABS(focus_totals.focus_effective_cost - raw_totals.raw_effective_cost) > 0.01
