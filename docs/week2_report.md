# Week 2 Progress Report — FOCUS 1.0 Normalization & dbt DuckDB Modeling

**Project:** FinOpsFlow — Cloud Cost Intelligence & Unit Economics Engine (`ITS/DA/2516`)  
**Phase:** Month 1, Week 2 (Implementation Phase 2 — Dec 16 & Dec 17)  
**Author:** Gurram Ramakrishna (`@gurramramakrishna23`)  
**Date:** 2026-12-17  

---

## 1. Week 2 Objectives (Per Project Specification)

1. **Data Engineering & FOCUS (Python, DuckDB):**  
   Map raw AWS CUR (`lineItem/UnblendedCost`, `lineItem/BlendedCost`, `lineItem/ProductCode`) and Azure billing (`CostInBillingCurrency`, `MeterCategory`, `PricingModel`) into strict **FOCUS 1.0** schema columns (`BilledCost`, `EffectiveCost`, `ServiceCategory`, `ServiceSubcategory`, `ChargeCategory`, `PricingCategory`, `ConsumedUnit`) with unified multi-cloud resource/service taxonomy.
2. **Analytics Modeling & Validation (`dbt-duckdb`):**  
   Configure `dbt` (`dbt-duckdb`) on top of DuckDB (`data/olap/finopsflow.duckdb`), build SQL transformation models grouped by `Day`, `Account`, and `ServiceCategory`, and validate cross-cloud parity between AWS EC2 and Azure Virtual Machines.

---

## 2. Implemented Deliverables

### A. Module 03 — FOCUS 1.0 Normalization & Parity Validator (`modules/module_03_focus_normalization/`)
- **[`focus_schema.py`](../modules/module_03_focus_normalization/focus_schema.py)**: Canonical FOCUS 1.0 column contract (`FOCUS_1_0_COLUMNS`), cross-cloud service taxonomy (`Compute`, `Storage`, `Databases`, `Networking`, `Analytics`), unit normalization (`Hrs`/`Hours` -> `Hours`, `GB-Mo` -> `GB-Months`), region lookup, pricing/charge category mappings, and `validate_focus_dataframe`.
- **[`focus_normalizer.py`](../modules/module_03_focus_normalization/focus_normalizer.py)**: Pandas and DuckDB FOCUS 1.0 normalizers (`normalize_aws_cur_df_to_focus`, `normalize_azure_billing_df_to_focus`, `normalize_duckdb_warehouse_to_focus`) materializing `focus_cost_and_usage` and `focus_daily_account_service_vw`.
- **[`parity_validator.py`](../modules/module_03_focus_normalization/parity_validator.py)**: `validate_cross_cloud_parity` verifying exact cost/row reconciliation against raw DuckDB staging (`aws_cur_raw`, `azure_billing_raw`) and uniform `Compute` / `Virtual Machine` / `Hours` parity between AWS `AmazonEC2` and Azure `Virtual Machines`.

### B. `dbt` Analytics Project (`dbt/`)
- **Project & Profile:** [`dbt/dbt_project.yml`](../dbt/dbt_project.yml), [`dbt/profiles.yml`](../dbt/profiles.yml) (using `FINOPSFLOW_DUCKDB_PATH` with default `../data/olap/finopsflow.duckdb`), and shared Jinja macros in [`dbt/macros/focus_mappings.sql`](../dbt/macros/focus_mappings.sql).
- **Staging Views:** `stg_aws_cur_focus` and `stg_azure_billing_focus` projecting raw DuckDB sources into uniform FOCUS 1.0 columns.
- **Mart Tables:**
  - `fct_focus_cost_and_usage`: Unified multi-cloud FOCUS 1.0 fact table (`1,000,000` rows).
  - `mart_daily_account_service_spend`: Daily spend & commitment-savings rollup grouped by `charge_date` (`Day`), `billing_account_id` (`Account`), and `service_category` (`ServiceCategory`) (`5,580` grouped rows).
  - `mart_cross_cloud_compute_parity`: Side-by-side AWS EC2 vs. Azure VM daily compute rate & usage comparison.
- **Data Tests (`47` total):** Schema `not_null`, `unique`, and `accepted_values` tests plus singular reconciliation (`assert_focus_cost_reconciliation.sql`), non-negative cost (`assert_non_negative_focus_costs.sql`), and VM unit parity (`assert_compute_unit_parity.sql`) assertions.

### C. Week 2 Pipeline Runner & Storage/Pruning Finalization
- **[`run_week2_pipeline.py`](../scripts/run_week2_pipeline.py)**: Orchestrates DuckDB FOCUS normalization, cross-cloud parity checks, `dbt run`, and `dbt test`, capturing results in [`week2_focus_dbt_summary.json`](./week2_focus_dbt_summary.json).
- Finalized CSV-vs-Parquet/DuckDB storage compression metrics and partition/row-group pruning verification in [`run_week1_pipeline.py`](../scripts/run_week1_pipeline.py).

---

## 3. Verification & Benchmark Results (1,000,000 Rows)

Measured on `data/olap/finopsflow.duckdb` (`duckdb 1.5.6`, `dbt-core 1.12.8`, `dbt-duckdb 1.11.1`) across `500,000` AWS CUR + `500,000` Azure billing rows (`2026-09-01` to `2026-11-29`):

- **FOCUS Normalization (`focus_cost_and_usage`):** `1,000,000` rows normalized in **2.198 s** (`0.0` billed/effective cost drift vs. raw staging, `0` negative rows, `0` null identifier rows).
- **dbt Execution:**
  - `dbt run`: **5 / 5 models passed** (`5.517 s` total; `3.19 s` model execution)
  - `dbt test`: **47 / 47 data tests passed** (`3.254 s` total; `2.50 s` test execution)
- **Cross-Cloud Compute Parity (AWS EC2 vs. Azure VMs):**

| Provider | Service | ServiceCategory | ConsumedUnit | Line Items | Distinct Resources | Total Hours | Effective Cost (USD) | Avg Effective Rate ($/hr) |
|---|---|---|---|---:|---:|---:|---:|---:|
| `AWS` | `AmazonEC2` | `Compute` | `Hours` | 83,323 | 500 | 1,995,486.35 | 195,149.27 | 0.097795 |
| `Azure` | `Virtual Machines` | `Compute` | `Hours` | 83,090 | 450 | 1,988,458.80 | 375,947.79 | 0.189065 |

---

## 4. Next Steps (Week 3 Plan)

1. Ingest business telemetry (`business_metrics.csv` / DAU, customers, transactions, revenue) via Module 01 and join against `mart_daily_account_service_spend` to compute unit economics (`Cost per DAU`, `Cost per Transaction`, `Gross Margin Impact`).
2. Build BI dashboard scaffolding connected to DuckDB / `dbt` marts.
