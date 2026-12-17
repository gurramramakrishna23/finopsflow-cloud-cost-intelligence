-- Verifies AWS EC2 and Azure VMs share uniform Compute / Virtual Machine / Hours parity.
SELECT
    provider_name,
    service_name,
    service_category,
    service_subcategory,
    consumed_unit
FROM {{ ref('fct_focus_cost_and_usage') }}
WHERE (
        (provider_name = 'AWS' AND service_name = 'AmazonEC2')
        OR (provider_name = 'Azure' AND service_name = 'Virtual Machines')
      )
  AND (
        service_category <> 'Compute'
        OR service_subcategory <> 'Virtual Machine'
        OR consumed_unit <> 'Hours'
      )
