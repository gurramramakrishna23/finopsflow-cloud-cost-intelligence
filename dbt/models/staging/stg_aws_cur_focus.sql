SELECT
    CAST("identity/LineItemId" AS VARCHAR) AS charge_id,
    'AWS' AS provider_name,
    'Amazon Web Services' AS publisher_name,
    CAST("lineItem/UsageAccountId" AS VARCHAR) AS billing_account_id,
    CAST(COALESCE("bill/PayerAccountId", "lineItem/UsageAccountId") AS VARCHAR) AS billing_account_name,
    CAST(STRFTIME(CAST("bill/BillingPeriodStartDate" AS TIMESTAMP), '%Y-%m-%d') AS DATE) AS billing_period_start,
    CAST("lineItem/UsageStartDate" AS VARCHAR) AS charge_period_start,
    CAST(usage_date AS DATE) AS charge_date,
    CAST(billing_month AS VARCHAR) AS billing_month,
    CASE TRIM(CAST("lineItem/LineItemType" AS VARCHAR))
        WHEN 'Usage' THEN 'Usage'
        WHEN 'SavingsPlanCoveredUsage' THEN 'Usage'
        WHEN 'DiscountedUsage' THEN 'Usage'
        WHEN 'RIFee' THEN 'Purchase'
        WHEN 'Fee' THEN 'Purchase'
        WHEN 'Tax' THEN 'Tax'
        WHEN 'Credit' THEN 'Credit'
        ELSE 'Usage'
    END AS charge_category,
    CASE TRIM(CAST("lineItem/LineItemType" AS VARCHAR))
        WHEN 'Usage' THEN 'Standard'
        WHEN 'SavingsPlanCoveredUsage' THEN 'Committed'
        WHEN 'DiscountedUsage' THEN 'Committed'
        WHEN 'SpotUsage' THEN 'Dynamic'
        ELSE 'Standard'
    END AS pricing_category,
    {{ focus_service_category('AWS', '"lineItem/ProductCode"') }} AS service_category,
    {{ focus_service_subcategory('AWS', '"lineItem/ProductCode"') }} AS service_subcategory,
    CAST("lineItem/ProductCode" AS VARCHAR) AS service_name,
    CAST("lineItem/ResourceId" AS VARCHAR) AS resource_id,
    CAST("lineItem/ResourceId" AS VARCHAR) AS resource_name,
    CAST("product/region" AS VARCHAR) AS region_id,
    {{ focus_region_name('"product/region"') }} AS region_name,
    CAST("lineItem/UsageAmount" AS DOUBLE) AS consumed_quantity,
    {{ focus_consumed_unit('"pricing/unit"') }} AS consumed_unit,
    CAST("lineItem/UnblendedCost" AS DOUBLE) AS billed_cost,
    CAST(COALESCE("lineItem/BlendedCost", "lineItem/UnblendedCost") AS DOUBLE) AS effective_cost,
    CAST("lineItem/CurrencyCode" AS VARCHAR) AS billing_currency,
    COALESCE(NULLIF(TRIM(CAST("resourceTags/user:Environment" AS VARCHAR)), ''), 'unassigned') AS environment,
    COALESCE(NULLIF(TRIM(CAST("resourceTags/user:Project" AS VARCHAR)), ''), 'unassigned') AS project_id,
    json_object(
        'env', COALESCE("resourceTags/user:Environment", 'unassigned'),
        'project', COALESCE("resourceTags/user:Project", 'unassigned'),
        'cost_center', COALESCE("resourceTags/user:CostCenter", 'unassigned')
    )::VARCHAR AS tags
FROM {{ source('raw_finops', 'aws_cur_raw') }}
