# Work Distribution & Execution Plan

**Project:** `"FinOpsFlow": Cloud Cost Intelligence & Unit Economics Engine` (`ITS/DA/2516`)  
**Batch:** `24.1` — Data Analytics (3 Months)  
**Assigned Team Group:** Group No. 14  
**Execution Mode:** **Individual / Solo Execution** (direct commits on `main` per Infotact SOP Sections 4.2, 4.4 & 10.13)  
**Active Contributor:** Gurram Ramakrishna (`@gurramramakrishna23`, `gurramramakrishna79@gmail.com`)

---

## Ownership Matrix (Both Project Tracks)

Because this project is being executed individually, Gurram Ramakrishna owns end-to-end delivery across both the **Data Engineering & FOCUS** track and the **Analytics Modeling & UI** track:

| Week | Data Engineering & FOCUS Track | Analytics Modeling & UI Track | Owner | Status |
|---|---|---|---|---|
| **Week 1** | Obfuscated mock AWS CUR & Azure billing generation, schema validation, and chunked ZSTD Hive-partitioned Parquet ingestion | Local DuckDB OLAP instance setup, external Parquet views, sorted staging tables, and sub-second 1M-row aggregation benchmarks | Gurram Ramakrishna | **Completed** |
| **Week 2** | FOCUS 1.0 normalization rules (`EffectiveCost`, `BilledCost`, unified service/resource mapping, cross-cloud EC2 vs Azure VM parity) | `dbt-duckdb` configuration and SQL transformation models grouped by `Day`, `Account`, and `ServiceCategory` | Gurram Ramakrishna | **Completed** |
| **Week 3** | Secondary Daily Active Users (DAU) & business metrics ingestion and cost allocation joins | BI dashboard scaffolding connected to `dbt` analytical views | Gurram Ramakrishna | Upcoming |
| **Week 4** | Algorithmic spend anomaly detection (Isolation Forest + webhook alerting) | Sankey spend-allocation flow & waterfall unit-cost variance charts | Gurram Ramakrishna | Upcoming |
