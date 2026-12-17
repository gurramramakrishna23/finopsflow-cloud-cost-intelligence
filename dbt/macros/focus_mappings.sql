{% macro focus_service_category(provider_name, service_expr) %}
{% if provider_name == 'AWS' %}
CASE TRIM(CAST({{ service_expr }} AS VARCHAR))
    WHEN 'AmazonEC2' THEN 'Compute'
    WHEN 'EC2' THEN 'Compute'
    WHEN 'AWSLambda' THEN 'Compute'
    WHEN 'Lambda' THEN 'Compute'
    WHEN 'AmazonEKS' THEN 'Compute'
    WHEN 'EKS' THEN 'Compute'
    WHEN 'AmazonS3' THEN 'Storage'
    WHEN 'S3' THEN 'Storage'
    WHEN 'AmazonRDS' THEN 'Databases'
    WHEN 'RDS' THEN 'Databases'
    WHEN 'AmazonRedshift' THEN 'Analytics'
    WHEN 'Redshift' THEN 'Analytics'
    ELSE 'Other'
END
{% elif provider_name == 'Azure' %}
CASE TRIM(CAST({{ service_expr }} AS VARCHAR))
    WHEN 'Virtual Machines' THEN 'Compute'
    WHEN 'Azure Kubernetes Service' THEN 'Compute'
    WHEN 'Azure Functions' THEN 'Compute'
    WHEN 'Storage' THEN 'Storage'
    WHEN 'Azure SQL Database' THEN 'Databases'
    WHEN 'Azure Databricks' THEN 'Analytics'
    WHEN 'Bandwidth' THEN 'Networking'
    ELSE 'Other'
END
{% else %}
'Other'
{% endif %}
{% endmacro %}


{% macro focus_service_subcategory(provider_name, service_expr) %}
{% if provider_name == 'AWS' %}
CASE TRIM(CAST({{ service_expr }} AS VARCHAR))
    WHEN 'AmazonEC2' THEN 'Virtual Machine'
    WHEN 'EC2' THEN 'Virtual Machine'
    WHEN 'AWSLambda' THEN 'Serverless Compute'
    WHEN 'Lambda' THEN 'Serverless Compute'
    WHEN 'AmazonEKS' THEN 'Container Orchestration'
    WHEN 'EKS' THEN 'Container Orchestration'
    WHEN 'AmazonS3' THEN 'Object Storage'
    WHEN 'S3' THEN 'Object Storage'
    WHEN 'AmazonRDS' THEN 'Managed Relational Database'
    WHEN 'RDS' THEN 'Managed Relational Database'
    WHEN 'AmazonRedshift' THEN 'Data Warehouse & Analytics'
    WHEN 'Redshift' THEN 'Data Warehouse & Analytics'
    ELSE CAST({{ service_expr }} AS VARCHAR)
END
{% elif provider_name == 'Azure' %}
CASE TRIM(CAST({{ service_expr }} AS VARCHAR))
    WHEN 'Virtual Machines' THEN 'Virtual Machine'
    WHEN 'Azure Kubernetes Service' THEN 'Container Orchestration'
    WHEN 'Azure Functions' THEN 'Serverless Compute'
    WHEN 'Storage' THEN 'Object Storage'
    WHEN 'Azure SQL Database' THEN 'Managed Relational Database'
    WHEN 'Azure Databricks' THEN 'Data Warehouse & Analytics'
    WHEN 'Bandwidth' THEN 'Data Transfer'
    ELSE CAST({{ service_expr }} AS VARCHAR)
END
{% else %}
CAST({{ service_expr }} AS VARCHAR)
{% endif %}
{% endmacro %}


{% macro focus_consumed_unit(unit_expr) %}
CASE LOWER(TRIM(CAST({{ unit_expr }} AS VARCHAR)))
    WHEN 'hrs' THEN 'Hours'
    WHEN 'hr' THEN 'Hours'
    WHEN 'hour' THEN 'Hours'
    WHEN 'hours' THEN 'Hours'
    WHEN 'gb-mo' THEN 'GB-Months'
    WHEN 'gb-month' THEN 'GB-Months'
    WHEN 'gb-months' THEN 'GB-Months'
    WHEN 'gb' THEN 'GB'
    WHEN 'gb-sec' THEN 'GB-Seconds'
    WHEN 'gb-second' THEN 'GB-Seconds'
    WHEN 'gb-seconds' THEN 'GB-Seconds'
    WHEN 'dbus' THEN 'DBUs'
    WHEN 'dbu' THEN 'DBUs'
    ELSE COALESCE(NULLIF(TRIM(CAST({{ unit_expr }} AS VARCHAR)), ''), 'Units')
END
{% endmacro %}


{% macro focus_region_name(region_expr) %}
CASE LOWER(TRIM(CAST({{ region_expr }} AS VARCHAR)))
    WHEN 'us-east-1' THEN 'US East (N. Virginia)'
    WHEN 'us-west-2' THEN 'US West (Oregon)'
    WHEN 'ap-south-1' THEN 'Asia Pacific (Mumbai)'
    WHEN 'eu-west-1' THEN 'Europe (Ireland)'
    WHEN 'eastus' THEN 'East US'
    WHEN 'westus2' THEN 'West US 2'
    WHEN 'centralindia' THEN 'Central India'
    WHEN 'westeurope' THEN 'West Europe'
    WHEN 'us-central1' THEN 'Iowa (us-central1)'
    ELSE COALESCE(NULLIF(TRIM(CAST({{ region_expr }} AS VARCHAR)), ''), 'Global')
END
{% endmacro %}
