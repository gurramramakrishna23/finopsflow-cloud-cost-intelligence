SELECT
    CAST("BillingRecordId" AS VARCHAR) AS charge_id,
    'Azure' AS provider_name,
    'Microsoft' AS publisher_name,
    CAST("SubscriptionId" AS VARCHAR) AS billing_account_id,
    CAST(COALESCE("SubscriptionName", "SubscriptionId") AS VARCHAR) AS billing_account_name,
    CAST("BillingPeriodStartDate" AS DATE) AS billing_period_start,
    CAST(STRFTIME(CAST(usage_date AS TIMESTAMP), '%Y-%m-%dT00:00:00Z') AS VARCHAR) AS charge_period_start,
    CAST(usage_date AS DATE) AS charge_date,
    CAST(billing_month AS VARCHAR) AS billing_month,
    'Usage' AS charge_category,
    CASE TRIM(CAST("PricingModel" AS VARCHAR))
        WHEN 'OnDemand' THEN 'Standard'
        WHEN 'Reservation' THEN 'Committed'
        WHEN 'SavingsPlan' THEN 'Committed'
        WHEN 'Spot' THEN 'Dynamic'
        ELSE 'Standard'
    END AS pricing_category,
    {{ focus_service_category('Azure', '"MeterCategory"') }} AS service_category,
    {{ focus_service_subcategory('Azure', '"MeterCategory"') }} AS service_subcategory,
    CAST("MeterCategory" AS VARCHAR) AS service_name,
    CAST("ResourceId" AS VARCHAR) AS resource_id,
    CAST("ResourceId" AS VARCHAR) AS resource_name,
    CAST("ResourceLocation" AS VARCHAR) AS region_id,
    {{ focus_region_name('"ResourceLocation"') }} AS region_name,
    CAST("Quantity" AS DOUBLE) AS consumed_quantity,
    {{ focus_consumed_unit('"UnitOfMeasure"') }} AS consumed_unit,
    CAST("CostInBillingCurrency" AS DOUBLE) AS billed_cost,
    CAST("CostInBillingCurrency" AS DOUBLE) AS effective_cost,
    CAST("BillingCurrency" AS VARCHAR) AS billing_currency,
    COALESCE(json_extract_string("Tags", '$.env'), 'unassigned') AS environment,
    COALESCE(json_extract_string("Tags", '$.project'), 'unassigned') AS project_id,
    COALESCE(CAST("Tags" AS VARCHAR), '{}') AS tags
FROM {{ source('raw_finops', 'azure_billing_raw') }}
