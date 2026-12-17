# FinOpsFlow — Cloud Cost Intelligence & Unit Economics Engine

FinOpsFlow is a multi-cloud FinOps analytics and unit-economics engine designed to ingest raw **AWS Cost & Usage Reports (CUR)** and **Azure Enterprise/MCA billing** datasets, store them in compressed **Apache Parquet** lakes, query hundreds of millions of billing rows at sub-second speed in **DuckDB**, normalize records into the **FOCUS 1.0** schema, and join infrastructure spend with business telemetry (DAU, customers, transactions, revenue) to surface true **Cost per Unit** metrics and spend anomalies.

> **Internship Track:** Infotact Solutions — Data Analytics (Project 2, Assignment `ITS/DA/2516`, Batch `24.1`)  
> **Execution Mode:** Individual / Solo Execution on `main` (per Infotact SOP Sections 4.2 & 4.4)

---

## Architecture Overview

```text
Raw Cloud Billing (AWS CUR CSV, Azure Billing CSV, Canonical Cloud Billing / Business Metrics)
  │
  ▼  Module 01: Data Ingestion & Validation (Python + Pandas + PyArrow)
  ├─ Schema validation, date/numeric checks, duplicate detection & safe file persistence
  ├─ Cloud provider normalization (AWS / Azure / GCP aliases)
  ├─ Deterministic obfuscated mock AWS CUR & Azure billing chunk generators
  └─ Streaming Hive-partitioned ZSTD Parquet writer (data/parquet/<source>/billing_month=YYYY-MM/)
          │
          ▼  Module 02: Local OLAP Warehouse (DuckDB)
          ├─ External Parquet views (read_parquet(..., hive_partitioning=true))
          ├─ Sorted columnar staging tables (aws_cur_raw, azure_billing_raw, unified_billing_staging)
          └─ EXPLAIN ANALYZE profiling & Hive partition/row-group pruning verification
                  │
                  ▼  Module 03 & dbt: FOCUS 1.0 Normalization & Marts (dbt-duckdb)
                  ├─ Unified FOCUS 1.0 fact table (fct_focus_cost_and_usage)
                  ├─ Daily/Account/ServiceCategory mart (mart_daily_account_service_spend)
                  └─ Cross-cloud compute parity checks (AWS EC2 vs. Azure VMs)
```

---

## Repository Structure

```text
FinOpsFlow/
├── modules/
│   ├── module_01_data_ingestion/
│   │   ├── __init__.py                 # High-level ingest_csv() & public exports
│   │   ├── csv_loader.py               # UTF-8/BOM & stream-safe CSV loader
│   │   ├── data_validator.py           # Billing & business metrics schema/quality checks
│   │   ├── file_handler.py             # Path-traversal-safe validated CSV persistence
│   │   ├── provider_mapper.py          # Column snake_case & AWS/Azure/GCP normalization
│   │   ├── mock_billing_generator.py   # Chunked obfuscated AWS CUR & Azure dataset generators
│   │   └── parquet_ingestor.py         # Streaming ZSTD Hive-partitioned Parquet pipeline
│   └── module_02_olap_warehouse/
│       ├── __init__.py
│       ├── duckdb_engine.py            # Tuned DuckDB OLAP warehouse & benchmark suite
│       └── query_profiler.py           # EXPLAIN ANALYZE & Parquet pruning verifier
│   └── module_03_focus_normalization/
│       ├── __init__.py
│       ├── focus_schema.py             # FOCUS 1.0 contract, service taxonomy & validators
│       ├── focus_normalizer.py         # AWS CUR & Azure billing -> FOCUS 1.0 normalizers
│       └── parity_validator.py         # Cost reconciliation & EC2 vs VM parity checks
├── dbt/
│   ├── dbt_project.yml                 # dbt-duckdb project config
│   ├── profiles.yml                    # DuckDB connection profile (FINOPSFLOW_DUCKDB_PATH)
│   ├── macros/focus_mappings.sql       # Shared FOCUS taxonomy, unit & region Jinja macros
│   ├── models/
│   │   ├── staging/                    # stg_aws_cur_focus, stg_azure_billing_focus
│   │   └── marts/                      # fct_focus_cost_and_usage, mart_daily_account_service_spend, mart_cross_cloud_compute_parity
│   └── tests/                          # Reconciliation, non-negative & VM parity dbt tests
├── scripts/
│   ├── run_week1_pipeline.py           # End-to-end Week 1 generator -> Parquet -> DuckDB runner
│   └── run_week2_pipeline.py           # End-to-end Week 2 FOCUS 1.0 & dbt runner
├── samples/
│   ├── sample_aws_cur.csv              # 100-row obfuscated mock AWS CUR sample
│   └── sample_azure_billing.csv        # 100-row obfuscated mock Azure billing sample
├── tests/
│   ├── test_data_ingestion.py          # 36 unit & integration tests for CSV ingestion/validation
│   ├── test_week1_parquet_and_olap.py  # 9 tests for Parquet, DuckDB OLAP, pruning & storage metrics
│   └── test_week2_focus_and_dbt.py     # 5 tests for FOCUS 1.0 normalization, parity & dbt models
├── docs/
│   ├── architecture.md                 # End-to-end architecture & module contracts
│   ├── week1_report.md                 # Week 1 progress report & 1M-row benchmark results
│   ├── week1_benchmark_summary.json    # Captured JSON output from 1M-row benchmark run
│   ├── week2_report.md                 # Week 2 progress report & FOCUS/dbt verification
│   ├── week2_focus_dbt_summary.json    # Captured JSON output from 1M-row FOCUS & dbt run
│   └── work_distribution.md            # Solo execution plan & Week 1–4 milestone log
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## Week-Wise Roadmap & Current Status

| Phase | Data Engineering & FOCUS | Analytics Modeling & UI | Status |
|---|---|---|---|
| **Week 1** | **Billing Ingestion:** Chunked pipeline generating & ingesting obfuscated mock AWS CUR and Azure billing CSVs into ZSTD Hive-partitioned local Parquet files | **OLAP Setup:** Local DuckDB instance configured with columnar sorting, external Parquet views, and sub-second million-row aggregations | **Completed** |
| **Week 2** | **FOCUS Normalization:** Map AWS CUR (`lineItem/UnblendedCost`, `lineItem/BlendedCost`) and Azure billing (`CostInBillingCurrency`) into strict FOCUS 1.0 columns (`EffectiveCost`, `BilledCost`) with EC2 vs. VM parity checks | **Data Transformation (`dbt`):** `dbt-duckdb` staging views, `fct_focus_cost_and_usage`, and `mart_daily_account_service_spend` grouped by `Day`, `Account`, and `ServiceCategory` | **Completed** |
| **Week 3** | **Unit Economics Join:** Ingest Daily Active Users (DAU) & business metrics and allocate shared infra costs across units | **Dashboard Scaffolding:** Connect BI/dashboard views to optimized `dbt` views | Planned |
| **Week 4** | **Anomaly Detection:** Isolation Forest spend-spike scanner with webhook alerts | **Refine & Polish:** Sankey spend-allocation flow and waterfall variance charts | Planned |

---

## Verified Week 1 Benchmark (1,000,000 Rows)

Measured on local DuckDB (`duckdb 1.5.6`) over **500,000 AWS CUR** + **500,000 Azure billing** rows (`2026-09-01` to `2026-11-29`, 3 monthly Hive partitions):

- **Parquet Ingestion:**
  - AWS CUR (`500,000` rows -> `15` ZSTD Parquet files): `18.67 MB` (`18,671,337` bytes) in `23.95 s`
  - Azure Billing (`500,000` rows -> `15` ZSTD Parquet files): `18.43 MB` (`18,433,692` bytes) in `15.68 s`
- **DuckDB OLAP Database (`finopsflow.duckdb`):** `44.262 MB` for `1,000,000` staged rows
- **Query Latencies (3-run average across 1,000,000 rows):**
  - `monthly_effective_cost_by_provider`: **23.88 ms** (`22.40 ms` min)
  - `provider_service_category_rollup`: **36.38 ms** (`35.77 ms` min)
  - `environment_region_matrix` (including `COUNT(DISTINCT resource_id)`): **89.52 ms** (`86.99 ms` min)

---

## Quick Start & Validation

### 1. Install Dependencies

```powershell
python -m pip install -r requirements.txt
```

### 2. Run Automated Tests

```powershell
python -m pytest -v
```

All **50 tests** (`36` Module 01 ingestion/validation tests + `9` Week 1 Parquet/DuckDB/pruning tests + `5` Week 2 FOCUS 1.0 & `dbt` tests) plus **47 dbt data tests** pass cleanly.

### 3. Run the End-to-End Week 1 Pipeline

Generate obfuscated mock datasets, ingest them into local Parquet partitions, initialize the DuckDB OLAP warehouse, and run query benchmarks:

```powershell
python scripts/run_week1_pipeline.py --aws-rows 500000 --azure-rows 500000 --chunk-size 100000 --iterations 3
```

### 4. Run the End-to-End Week 2 FOCUS 1.0 & dbt Pipeline

Normalize DuckDB staging tables into FOCUS 1.0, verify AWS EC2 vs. Azure VM cross-cloud parity, and run all `dbt` models and tests:

```powershell
python scripts/run_week2_pipeline.py
```
