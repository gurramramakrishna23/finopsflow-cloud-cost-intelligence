SELECT
    charge_date,
    billing_month,
    provider_name,
    service_name,
    service_category,
    service_subcategory,
    consumed_unit,
    COUNT(*) AS line_item_count,
    COUNT(DISTINCT resource_id) AS distinct_resources,
    ROUND(SUM(consumed_quantity), 4) AS total_hours,
    ROUND(SUM(billed_cost), 4) AS total_billed_cost,
    ROUND(SUM(effective_cost), 4) AS total_effective_cost,
    ROUND(SUM(effective_cost) / NULLIF(SUM(consumed_quantity), 0), 6) AS avg_effective_hourly_rate
FROM {{ ref('fct_focus_cost_and_usage') }}
WHERE (provider_name = 'AWS' AND service_name = 'AmazonEC2')
   OR (provider_name = 'Azure' AND service_name = 'Virtual Machines')
GROUP BY
    charge_date,
    billing_month,
    provider_name,
    service_name,
    service_category,
    service_subcategory,
    consumed_unit
ORDER BY
    charge_date,
    provider_name
