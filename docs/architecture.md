# FinOpsFlow Architecture

## 1. Design Principles

1. **Streaming Chunked Processing:** Cloud billing exports routinely span tens of millions of rows. Generators and CSV-to-Parquet ingestion operate in bounded memory chunks (`chunk_size` rows at a time) rather than materializing entire raw CSVs in RAM.
2. **Non-Destructive Validation:** Validation checks in `modules/module_01_data_ingestion/data_validator.py` record errors, warnings, and duplicate row indices explicitly in `ValidationResult` without silently dropping rows.
3. **Partitioned Columnar Storage:** Raw AWS CUR and Azure billing records are persisted as ZSTD-compressed Parquet files partitioned by `billing_month=YYYY-MM` with `100,000`-row groups so analytical engines skip irrelevant months and columns.
4. **High-Speed Local OLAP:** `FinOpsDuckDBWarehouse` (`modules/module_02_olap_warehouse/duckdb_engine.py`) tunes DuckDB memory limits, thread counts, `preserve_insertion_order = false`, and table sort orders (`billing_month, provider, usage_date, service_category`) for sub-second aggregations.

---

## 2. Module Breakdown

### Module 01 — Data Ingestion (`modules/module_01_data_ingestion/`)

- **`csv_loader.py`**: Loads local CSVs or binary/text streams with UTF-8 / UTF-8-SIG support, rejecting empty, null-byte, missing, or malformed CSVs via `CSVEmptyError`, `CSVMalformedError`, and `CSVLoadError`.
- **`provider_mapper.py`**: Normalizes column headers to lowercase `snake_case` and standardizes cloud provider aliases (`amazon web services` -> `AWS`, `microsoft azure` -> `Azure`, `google cloud platform` -> `GCP`) while preserving unknown providers for auditability.
- **`data_validator.py`**: Enforces required/critical columns, parses dates without numeric epoch coercion, rejects non-finite or negative costs, flags duplicate rows and key collisions, and returns structured `ValidationResult` payloads.
- **`file_handler.py`**: Enforces strict filename sanitization (`UnsafeFilenameError`, `FileAlreadyExistsError`) before saving validated CSVs under `data/raw/`.
- **`mock_billing_generator.py`**: Deterministically generates obfuscated mock AWS CUR (`identity/LineItemId`, `lineItem/ProductCode`, `lineItem/UnblendedCost`, `lineItem/BlendedCost`, `resourceTags/user:*`) and Azure EA/MCA billing (`BillingRecordId`, `MeterCategory`, `CostInBillingCurrency`, `EffectivePrice`, JSON `Tags`) using SHA-256 prefixed identifiers (`aws-acct-*`, `i-obf-*`, `az-sub-*`, `az-res-*`).
- **`parquet_ingestor.py`**: Validates required source columns for `aws_cur`, `azure_billing`, and canonical `cloud_billing`, extracts `usage_date` and `billing_month`, and writes ZSTD-compressed Hive-partitioned Parquet part files (`part-00000.parquet`, ...).

### Module 02 — OLAP Warehouse (`modules/module_02_olap_warehouse/`)

- **`duckdb_engine.py`**:
  - Configures DuckDB session pragmas (`threads`, `memory_limit`, `preserve_insertion_order = false`, `temp_directory`).
  - Exposes external Parquet views (`aws_cur_parquet_vw`, `azure_billing_parquet_vw`) via `read_parquet(..., hive_partitioning = true)`.
  - Materializes sorted columnar staging tables (`aws_cur_raw`, `azure_billing_raw`, `unified_billing_staging`) and the rollup view `monthly_provider_spend_vw`.
  - Provides analytical helpers (`get_warehouse_stats`, `query_monthly_spend_by_provider`, `query_top_services`, `run_olap_benchmark`).

---

## 3. Data Flow (Week 1 -> Week 4)

```mermaid
flowchart LR
    A["Mock AWS CUR & Azure Billing CSVs"] --> B["Chunked PyArrow Parquet Ingestor (ZSTD, Hive-Partitioned)"]
    B --> C["DuckDB External Parquet Views"]
    C --> D["Sorted DuckDB Staging Tables (unified_billing_staging)"]
    D --> E["Week 2: FOCUS 1.0 Normalization & dbt Models"]
    E --> F["Week 3: Unit Economics Join (DAU / Revenue Telemetry)"]
    F --> G["Week 4: Isolation Forest Anomaly Detection & Dashboard"]
```
