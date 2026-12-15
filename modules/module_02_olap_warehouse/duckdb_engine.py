"""High-speed local DuckDB OLAP warehouse configured for million-row billing analytics."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from .query_profiler import (
    ExplainAnalyzeReport,
    PruningVerificationResult,
    explain_analyze_query,
    verify_warehouse_pruning,
)

DEFAULT_DB_PATH: Path = Path("data") / "olap" / "finopsflow.duckdb"


@dataclass(frozen=True)
class DuckDBConfig:
    """Configuration for optimizing a local DuckDB OLAP instance."""

    db_path: Path = DEFAULT_DB_PATH
    memory_limit: str = "2GB"
    threads: int = max(1, min(os.cpu_count() or 4, 8))
    preserve_insertion_order: bool = False
    temp_directory: Path | None = None


@dataclass(frozen=True)
class BenchmarkQueryResult:
    """Execution metrics for a single OLAP analytical benchmark query."""

    query_name: str
    description: str
    iterations: int
    min_ms: float
    avg_ms: float
    max_ms: float
    result_rows: int

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of query timing results."""
        return {
            "query_name": self.query_name,
            "description": self.description,
            "iterations": self.iterations,
            "min_ms": round(self.min_ms, 3),
            "avg_ms": round(self.avg_ms, 3),
            "max_ms": round(self.max_ms, 3),
            "result_rows": self.result_rows,
        }


def _to_duckdb_glob(directory: Path) -> str:
    """Convert a local directory path to a POSIX-style recursive Parquet glob."""
    posix_root = directory.resolve().as_posix().rstrip("/")
    return f"{posix_root}/**/*.parquet"


def _quote_sql_literal(value: str) -> str:
    """Escape single quotes for safe SQL string literals."""
    return "'" + value.replace("'", "''") + "'"


class FinOpsDuckDBWarehouse:
    """Manages local DuckDB OLAP setup, Parquet registration, and analytical queries."""

    def __init__(self, config: DuckDBConfig | None = None) -> None:
        self.config = config or DuckDBConfig()
        db_file = Path(self.config.db_path)
        db_file.parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(str(db_file))
        self._apply_olap_pragmas()

    def __enter__(self) -> FinOpsDuckDBWarehouse:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying DuckDB connection."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _apply_olap_pragmas(self) -> None:
        """Configure DuckDB engine settings for large-scale columnar aggregations."""
        self._conn.execute(f"SET threads TO {int(self.config.threads)};")
        self._conn.execute(
            f"SET memory_limit = {_quote_sql_literal(self.config.memory_limit)};"
        )
        preserve_val = "true" if self.config.preserve_insertion_order else "false"
        self._conn.execute(f"SET preserve_insertion_order = {preserve_val};")

        temp_dir = self.config.temp_directory or (
            Path(self.config.db_path).parent / "duckdb_temp"
        )
        temp_dir.mkdir(parents=True, exist_ok=True)
        self._conn.execute(
            f"SET temp_directory = {_quote_sql_literal(temp_dir.resolve().as_posix())};"
        )

    def register_parquet_sources(
        self,
        *,
        aws_parquet_dir: str | Path | None = None,
        azure_parquet_dir: str | Path | None = None,
    ) -> list[str]:
        """Register Hive-partitioned Parquet views and materialized OLAP staging tables."""
        registered: list[str] = []
        union_parts: list[str] = []

        if aws_parquet_dir is not None:
            aws_dir = Path(aws_parquet_dir)
            if not any(aws_dir.rglob("*.parquet")):
                raise FileNotFoundError(f"No Parquet files found in {aws_dir}")
            aws_glob = _quote_sql_literal(_to_duckdb_glob(aws_dir))
            self._conn.execute(
                f"""
                CREATE OR REPLACE VIEW aws_cur_parquet_vw AS
                SELECT * FROM read_parquet({aws_glob}, hive_partitioning = true);
                """
            )
            self._conn.execute(
                """
                CREATE OR REPLACE TABLE aws_cur_raw AS
                SELECT *
                FROM aws_cur_parquet_vw
                ORDER BY billing_month, usage_date, "lineItem/ProductCode";
                """
            )
            registered.append("aws_cur_raw")
            union_parts.append(
                """
                SELECT
                    "identity/LineItemId" AS record_id,
                    'AWS' AS provider,
                    CAST(billing_month AS VARCHAR) AS billing_month,
                    CAST(usage_date AS DATE) AS usage_date,
                    "lineItem/UsageAccountId" AS account_id,
                    "lineItem/ProductCode" AS service_name,
                    "product/ProductFamily" AS service_category,
                    "lineItem/ResourceId" AS resource_id,
                    "product/region" AS region,
                    "resourceTags/user:Environment" AS environment,
                    "resourceTags/user:Project" AS project_id,
                    CAST("lineItem/UsageAmount" AS DOUBLE) AS usage_quantity,
                    "pricing/unit" AS usage_unit,
                    CAST("lineItem/UnblendedCost" AS DOUBLE) AS billed_cost,
                    CAST("lineItem/BlendedCost" AS DOUBLE) AS effective_cost,
                    "lineItem/CurrencyCode" AS currency
                FROM aws_cur_raw
                """
            )

        if azure_parquet_dir is not None:
            azure_dir = Path(azure_parquet_dir)
            if not any(azure_dir.rglob("*.parquet")):
                raise FileNotFoundError(f"No Parquet files found in {azure_dir}")
            azure_glob = _quote_sql_literal(_to_duckdb_glob(azure_dir))
            self._conn.execute(
                f"""
                CREATE OR REPLACE VIEW azure_billing_parquet_vw AS
                SELECT * FROM read_parquet({azure_glob}, hive_partitioning = true);
                """
            )
            self._conn.execute(
                """
                CREATE OR REPLACE TABLE azure_billing_raw AS
                SELECT *
                FROM azure_billing_parquet_vw
                ORDER BY billing_month, usage_date, "MeterCategory";
                """
            )
            registered.append("azure_billing_raw")
            union_parts.append(
                """
                SELECT
                    "BillingRecordId" AS record_id,
                    'Azure' AS provider,
                    CAST(billing_month AS VARCHAR) AS billing_month,
                    CAST(usage_date AS DATE) AS usage_date,
                    "SubscriptionId" AS account_id,
                    "MeterCategory" AS service_name,
                    "MeterSubCategory" AS service_category,
                    "ResourceId" AS resource_id,
                    "ResourceLocation" AS region,
                    COALESCE(json_extract_string("Tags", '$.env'), 'unassigned') AS environment,
                    COALESCE(json_extract_string("Tags", '$.project'), 'unassigned') AS project_id,
                    CAST("Quantity" AS DOUBLE) AS usage_quantity,
                    "UnitOfMeasure" AS usage_unit,
                    CAST("CostInBillingCurrency" AS DOUBLE) AS billed_cost,
                    CAST("CostInBillingCurrency" AS DOUBLE) AS effective_cost,
                    "BillingCurrency" AS currency
                FROM azure_billing_raw
                """
            )

        if not union_parts:
            raise ValueError(
                "At least one of aws_parquet_dir or azure_parquet_dir must be provided."
            )

        union_sql = "\nUNION ALL\n".join(union_parts)
        self._conn.execute(
            f"""
            CREATE OR REPLACE TABLE unified_billing_staging AS
            SELECT *
            FROM ({union_sql})
            ORDER BY billing_month, provider, usage_date, service_category;
            """
        )
        registered.append("unified_billing_staging")

        # Pre-aggregated monthly rollup view for dashboarding and fast OLAP checks.
        self._conn.execute(
            """
            CREATE OR REPLACE VIEW monthly_provider_spend_vw AS
            SELECT
                billing_month,
                provider,
                service_category,
                COUNT(*) AS line_item_count,
                ROUND(SUM(usage_quantity), 4) AS total_usage_quantity,
                ROUND(SUM(billed_cost), 4) AS total_billed_cost,
                ROUND(SUM(effective_cost), 4) AS total_effective_cost
            FROM unified_billing_staging
            GROUP BY billing_month, provider, service_category;
            """
        )
        return registered

    def query_df(self, sql: str) -> pd.DataFrame:
        """Execute an analytical SQL query and return results as a Pandas DataFrame."""
        return self._conn.execute(sql).fetchdf()

    def get_warehouse_stats(self) -> dict[str, Any]:
        """Return row counts, date bounds, spend totals, and file size metrics."""
        summary_df = self.query_df(
            """
            SELECT
                COUNT(*) AS total_rows,
                COUNT(DISTINCT provider) AS provider_count,
                MIN(usage_date) AS min_usage_date,
                MAX(usage_date) AS max_usage_date,
                ROUND(SUM(billed_cost), 2) AS total_billed_cost,
                ROUND(SUM(effective_cost), 2) AS total_effective_cost
            FROM unified_billing_staging;
            """
        )
        row = summary_df.iloc[0]
        db_file = Path(self.config.db_path)
        db_size_mb = db_file.stat().st_size / (1024 * 1024) if db_file.exists() else 0.0
        return {
            "db_path": str(db_file),
            "db_size_mb": round(db_size_mb, 3),
            "total_rows": int(row["total_rows"]),
            "provider_count": int(row["provider_count"]),
            "min_usage_date": str(row["min_usage_date"])[:10],
            "max_usage_date": str(row["max_usage_date"])[:10],
            "total_billed_cost": float(row["total_billed_cost"] or 0.0),
            "total_effective_cost": float(row["total_effective_cost"] or 0.0),
        }

    def query_monthly_spend_by_provider(self) -> pd.DataFrame:
        """Aggregate monthly cloud spend and line item count by provider."""
        return self.query_df(
            """
            SELECT
                billing_month,
                provider,
                COUNT(*) AS line_item_count,
                ROUND(SUM(billed_cost), 2) AS total_billed_cost,
                ROUND(SUM(effective_cost), 2) AS total_effective_cost
            FROM unified_billing_staging
            GROUP BY billing_month, provider
            ORDER BY billing_month, provider;
            """
        )

    def query_top_services(self, limit: int = 10) -> pd.DataFrame:
        """Return top cloud services ranked by total effective cost."""
        return self.query_df(
            f"""
            SELECT
                provider,
                service_name,
                service_category,
                COUNT(*) AS line_item_count,
                ROUND(SUM(effective_cost), 2) AS total_effective_cost
            FROM unified_billing_staging
            GROUP BY provider, service_name, service_category
            ORDER BY total_effective_cost DESC
            LIMIT {int(limit)};
            """
        )

    def run_olap_benchmark(self, iterations: int = 3) -> list[BenchmarkQueryResult]:
        """Measure latency across representative Week 1 OLAP aggregation queries."""
        if iterations <= 0:
            raise ValueError("iterations must be > 0.")

        benchmark_queries: tuple[tuple[str, str, str], ...] = (
            (
                "monthly_effective_cost_by_provider",
                "Monthly SUM(effective_cost) and row counts grouped by billing_month and provider",
                """
                SELECT
                    billing_month,
                    provider,
                    COUNT(*) AS line_items,
                    SUM(effective_cost) AS total_effective_cost
                FROM unified_billing_staging
                GROUP BY billing_month, provider
                ORDER BY billing_month, provider;
                """,
            ),
            (
                "provider_service_category_rollup",
                "Service category cost and usage rollup across multi-cloud billing rows",
                """
                SELECT
                    provider,
                    service_category,
                    service_name,
                    COUNT(*) AS line_items,
                    SUM(usage_quantity) AS total_usage,
                    SUM(effective_cost) AS total_cost
                FROM unified_billing_staging
                GROUP BY provider, service_category, service_name
                ORDER BY total_cost DESC;
                """,
            ),
            (
                "environment_region_matrix",
                "Environment and region cost allocation matrix with resource cardinality",
                """
                SELECT
                    environment,
                    region,
                    COUNT(DISTINCT resource_id) AS distinct_resources,
                    SUM(effective_cost) AS total_cost
                FROM unified_billing_staging
                GROUP BY environment, region
                ORDER BY total_cost DESC;
                """,
            ),
        )

        results: list[BenchmarkQueryResult] = []
        for query_name, description, sql in benchmark_queries:
            timings_ms: list[float] = []
            last_row_count = 0
            for _ in range(iterations):
                t0 = time.perf_counter()
                df = self._conn.execute(sql).fetchdf()
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                timings_ms.append(elapsed_ms)
                last_row_count = len(df)

            results.append(
                BenchmarkQueryResult(
                    query_name=query_name,
                    description=description,
                    iterations=iterations,
                    min_ms=min(timings_ms),
                    avg_ms=sum(timings_ms) / len(timings_ms),
                    max_ms=max(timings_ms),
                    result_rows=last_row_count,
                )
            )
        return results

    def explain_analyze(
        self,
        sql: str,
        *,
        include_text: bool = True,
    ) -> ExplainAnalyzeReport:
        """Profile a SQL query via EXPLAIN (ANALYZE, FORMAT JSON) and parse scan stats."""
        return explain_analyze_query(self._conn, sql, include_text=include_text)

    def verify_pruning(
        self,
        target: str = "aws_cur_parquet_vw",
        *,
        billing_month: str,
    ) -> PruningVerificationResult:
        """Verify Hive-partition or row-group pruning for a warehouse view or table."""
        return verify_warehouse_pruning(
            self._conn,
            target=target,
            billing_month=billing_month,
        )
