"""Module 02 – Local OLAP Warehouse Setup (DuckDB) for FinOpsFlow."""

from __future__ import annotations

from .duckdb_engine import (
    DEFAULT_DB_PATH,
    BenchmarkQueryResult,
    DuckDBConfig,
    FinOpsDuckDBWarehouse,
)

__all__ = [
    "DEFAULT_DB_PATH",
    "BenchmarkQueryResult",
    "DuckDBConfig",
    "FinOpsDuckDBWarehouse",
]
