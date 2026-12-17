SELECT * FROM {{ ref('stg_aws_cur_focus') }}
UNION ALL
SELECT * FROM {{ ref('stg_azure_billing_focus') }}
