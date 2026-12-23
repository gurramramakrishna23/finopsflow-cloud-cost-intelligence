# FOCUS 1.0 Mapping & Cross-Cloud Parity Specification

**Project:** FinOpsFlow — Cloud Cost Intelligence & Unit Economics Engine (`ITS/DA/2516`)  
**Specification Version:** FinOps Open Cost and Usage Specification (`FOCUS 1.0`)  
**Implementing Modules:**
- [focus_schema.py](../modules/module_03_focus_normalization/focus_schema.py)
- [focus_normalizer.py](../modules/module_03_focus_normalization/focus_normalizer.py)
- [parity_validator.py](../modules/module_03_focus_normalization/parity_validator.py)
- `dbt` models under [dbt/models/staging/](../dbt/models/staging/) and [dbt/models/marts/](../dbt/models/marts/)

---

## 1. Canonical FOCUS 1.0 Output Schema (26 Columns)

Both AWS Cost & Usage Report (`aws_cur_raw`) and Azure EA/MCA billing (`azure_billing_raw`) inputs normalize identically into `FOCUS_1_0_COLUMNS`:

| FOCUS 1.0 Column | AWS CUR Source / Rule | Azure Billing Source / Rule | Required |
|---|---|---|---|
| `ChargeId` | `identity/LineItemId` | `BillingRecordId` | Yes |
| `ProviderName` | Literal `'AWS'` | Literal `'Azure'` | Yes |
| `PublisherName` | `'Amazon Web Services'` | `'Microsoft'` | Yes |
| `BillingAccountId` | `lineItem/UsageAccountId` | `SubscriptionId` | Yes |
| `BillingAccountName` | `COALESCE(bill/PayerAccountId, lineItem/UsageAccountId)` | `COALESCE(SubscriptionName, SubscriptionId)` | No |
| `BillingPeriodStart` | `bill/BillingPeriodStartDate` (`YYYY-MM-DD`) | `BillingPeriodStartDate` (`YYYY-MM-DD`) | Yes |
| `ChargePeriodStart` | `lineItem/UsageStartDate` (ISO UTC) | `Date` (`YYYY-MM-DDT00:00:00Z`) | Yes |
| `ChargeDate` | `usage_date` (`DATE`) | `usage_date` (`DATE`) | Yes |
| `BillingMonth` | `billing_month` (`YYYY-MM`) | `billing_month` (`YYYY-MM`) | Yes |
| `ChargeCategory` | Mapped from `lineItem/LineItemType` | `'Usage'` in SQL staging; `PricingModel` / charge type mapper in Python (`Usage`, `Credit`, `Tax`, `Purchase`, `Adjustment`) | Yes |
| `PricingCategory` | `Usage` → `Standard`, `SavingsPlanCoveredUsage`/`DiscountedUsage` → `Committed`, `SpotUsage` → `Dynamic` | `OnDemand` → `Standard`, `Reservation`/`SavingsPlan` → `Committed`, `Spot` → `Dynamic` | Yes |
| `ServiceCategory` | `SERVICE_TAXONOMY` / keyword fallback | `SERVICE_TAXONOMY` / keyword fallback | Yes |
| `ServiceSubcategory` | Unified subcategory (e.g., `Virtual Machine`) | Unified subcategory (e.g., `Virtual Machine`) | Yes |
| `ServiceName` | `lineItem/ProductCode` | `MeterCategory` | Yes |
| `ResourceId` | `lineItem/ResourceId` | `ResourceId` | Yes |
| `ResourceName` | `lineItem/ResourceId` | `ResourceId` | No |
| `RegionId` | `product/region` | `ResourceLocation` | Yes |
| `RegionName` | `REGION_NAME_MAP` lookup | `REGION_NAME_MAP` lookup | No |
| `ConsumedQuantity` | `lineItem/UsageAmount` (`DOUBLE`) | `Quantity` (`DOUBLE`) | Yes |
| `ConsumedUnit` | `UNIT_NORMALIZATION_MAP` (`Hrs` → `Hours`, `GB-Mo` → `GB-Months`) | `UNIT_NORMALIZATION_MAP` (`Hours` → `Hours`, `DBUs` → `DBUs`) | Yes |
| `BilledCost` | `lineItem/UnblendedCost` (`DOUBLE`) | `CostInBillingCurrency` (`DOUBLE`) | Yes |
| `EffectiveCost` | `COALESCE(lineItem/BlendedCost, lineItem/UnblendedCost)` (`DOUBLE`) | `CostInBillingCurrency` (`DOUBLE`) | Yes |
| `BillingCurrency` | Uppercased ISO code (`lineItem/CurrencyCode`, default `'USD'`) | Uppercased ISO code (`BillingCurrency`, default `'USD'`) | Yes |
| `Environment` | `resourceTags/user:Environment` (default `'unassigned'`) | JSON `Tags` keys `env` / `Environment` / `environment` (safe `json_valid` check) | No |
| `ProjectId` | `resourceTags/user:Project` (default `'unassigned'`) | JSON `Tags` keys `project` / `Project` / `project_id` / `Application` | No |
| `Tags` | JSON object (`env`, `project`, `cost_center`) | Raw JSON `Tags` string (default `'{}'`) | No |

---

## 2. Cross-Cloud Service Taxonomy Parity

| Cloud Workload | AWS Raw Service | Azure Raw Service | Unified `ServiceCategory` | Unified `ServiceSubcategory` | Unified `ConsumedUnit` |
|---|---|---|---|---|---|
| Virtual Machines | `AmazonEC2` | `Virtual Machines` | `Compute` | `Virtual Machine` | `Hours` |
| Kubernetes | `AmazonEKS` | `Azure Kubernetes Service` | `Compute` | `Container Orchestration` | `Hours` |
| Serverless | `AWSLambda` | `Azure Functions` | `Compute` | `Serverless Compute` | `GB-Seconds` / `Units` |
| Object Storage | `AmazonS3` | `Storage` | `Storage` | `Object Storage` | `GB-Months` / `GB` |
| Relational DB | `AmazonRDS` | `Azure SQL Database` | `Databases` | `Managed Relational Database` | `Hours` |
| Cloud Analytics | `AmazonRedshift` | `Azure Databricks` | `Analytics` | `Data Warehouse & Analytics` | `Hours` / `DBUs` |
| Network Egress | — | `Bandwidth` | `Networking` | `Data Transfer` | `GB` |

---

## 3. Validation, Credit Offsets, and Reconciliation Guarantees

1. **Cost & Quantity Validation (`validate_focus_dataframe`):**
   - `Usage`, `Purchase`, and `Tax` charges must have non-negative `BilledCost` and `EffectiveCost`.
   - `Credit` and `Adjustment` charges (including `Refund` → `Credit`) permit negative `BilledCost` / `EffectiveCost` offsets while emitting an audit warning counting negative offset rows.
   - `ConsumedQuantity` must be non-negative across all charge rows, and `ChargeId` must be unique and non-null.
2. **Parity & Financial Reconciliation (`validate_cross_cloud_parity` & `dbt test`):**
   - Total FOCUS `BilledCost` and `EffectiveCost` must reconcile against raw `aws_cur_raw` + `azure_billing_raw` totals within `cost_tolerance = 0.01`.
   - `mart_cross_cloud_compute_parity` and `dbt/tests/assert_compute_unit_parity.sql` enforce identical `Compute` / `Virtual Machine` / `Hours` classification across AWS EC2 and Azure VMs.
