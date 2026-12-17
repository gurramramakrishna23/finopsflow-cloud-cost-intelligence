SELECT
    charge_date,
    billing_month,
    provider_name,
    billing_account_id,
    billing_account_name,
    service_category,
    COUNT(*) AS line_item_count,
    COUNT(DISTINCT resource_id) AS distinct_resources,
    ROUND(SUM(consumed_quantity), 4) AS total_consumed_quantity,
    ROUND(SUM(billed_cost), 4) AS total_billed_cost,
    ROUND(SUM(effective_cost), 4) AS total_effective_cost,
    ROUND(SUM(billed_cost - effective_cost), 4) AS commitment_discount_savings,
    CASE
        WHEN SUM(billed_cost) > 0
            THEN ROUND(((SUM(billed_cost) - SUM(effective_cost)) / SUM(billed_cost)) * 100.0, 2)
        ELSE 0.0
    END AS effective_savings_pct
FROM {{ ref('fct_focus_cost_and_usage') }}
GROUP BY
    charge_date,
    billing_month,
    provider_name,
    billing_account_id,
    billing_account_name,
    service_category
ORDER BY
    charge_date,
    provider_name,
    billing_account_id,
    service_category
