-- Verifies no negative cost or consumed quantity values exist in FOCUS fact records.
SELECT
    charge_id,
    provider_name,
    billed_cost,
    effective_cost,
    consumed_quantity
FROM {{ ref('fct_focus_cost_and_usage') }}
WHERE billed_cost < 0
   OR effective_cost < 0
   OR consumed_quantity < 0
