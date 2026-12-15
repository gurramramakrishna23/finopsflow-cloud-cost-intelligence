"""Module 02 – Local OLAP Warehouse Setup (DuckDB) for FinOpsFlow."""

from __future__ import annotations

from .duckdb_engine import (
    DEFAULT_DB_PATH,
    BenchmarkQueryResult,
    DuckDBConfig,
    FinOpsDuckDBWarehouse,
)
from .query_profiler import (
    ExplainAnalyzeReport,
    PruningVerificationResult,
    TableScanStats,
    explain_analyze_query,
    verify_pruning_for_query,
    verify_warehouse_pruning,
)

__all__ = [
    "DEFAULT_DB_PATH",
    "BenchmarkQueryResult",
    "DuckDBConfig",
    "FinOpsDuckDBWarehouse",
    "TableScanStats",
    "ExplainAnalyzeReport",
    "PruningVerificationResult",
    "explain_analyze_query",
    "verify_pruning_for_query",
    "verify_warehouse_pruning",
]
