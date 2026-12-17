"""End-to-end Week 2 runner: FOCUS 1.0 normalization, cross-cloud parity, and dbt models."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import duckdb
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from modules.module_02_olap_warehouse import DuckDBConfig, FinOpsDuckDBWarehouse  # noqa: E402
from modules.module_03_focus_normalization import (  # noqa: E402
    normalize_duckdb_warehouse_to_focus,
    validate_cross_cloud_parity,
)


def _invoke_dbt(args: list[str], *, dbt_dir: Path, db_path: Path) -> dict[str, Any]:
    """Run a dbt CLI subcommand in-process against the target DuckDB file."""
    prev_db_env = os.environ.get("FINOPSFLOW_DUCKDB_PATH")
    os.environ["FINOPSFLOW_DUCKDB_PATH"] = str(db_path.resolve())
    start = time.perf_counter()
    try:
        runner = dbtRunner()
        res = runner.invoke(
            [
                *args,
                "--no-version-check",
                "--project-dir",
                str(dbt_dir),
                "--profiles-dir",
                str(dbt_dir),
            ]
        )
    finally:
        DuckDBConnectionManager.close_all_connections()
        if prev_db_env is None:
            os.environ.pop("FINOPSFLOW_DUCKDB_PATH", None)
        else:
            os.environ["FINOPSFLOW_DUCKDB_PATH"] = prev_db_env

    elapsed = time.perf_counter() - start
    node_results: list[dict[str, Any]] = []
    if res.result is not None:
        for item in getattr(res.result, "results", []):
            node_results.append(
                {
                    "unique_id": getattr(getattr(item, "node", None), "unique_id", ""),
                    "status": str(getattr(item, "status", "")),
                    "execution_time": round(float(getattr(item, "execution_time", 0.0) or 0.0), 4),
                }
            )

    if not res.success:
        exc_detail = f" ({res.exception})" if res.exception else ""
        raise RuntimeError(f"dbt {' '.join(args)} failed{exc_detail}: {node_results}")

    return {
        "command": f"dbt {' '.join(args)}",
        "success": bool(res.success),
        "duration_seconds": round(elapsed, 4),
        "node_count": len(node_results),
        "nodes": node_results,
    }


def run_week2_pipeline(
    *,
    db_path: Path = PROJECT_ROOT / "data" / "olap" / "finopsflow.duckdb",
    dbt_dir: Path = PROJECT_ROOT / "dbt",
    aws_parquet_dir: Path | None = PROJECT_ROOT / "data" / "parquet" / "aws_cur",
    azure_parquet_dir: Path | None = PROJECT_ROOT / "data" / "parquet" / "azure_billing",
    summary_output: Path | None = None,
) -> dict[str, Any]:
    """Execute FOCUS 1.0 normalization, cross-cloud parity checks, and dbt models/tests."""
    with FinOpsDuckDBWarehouse(DuckDBConfig(db_path=db_path)) as warehouse:
        existing_tables = {
            row[0]
            for row in warehouse._conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main';"
            ).fetchall()
        }
        if not {"aws_cur_raw", "azure_billing_raw"}.issubset(existing_tables):
            warehouse.register_parquet_sources(
                aws_parquet_dir=aws_parquet_dir,
                azure_parquet_dir=azure_parquet_dir,
            )

        focus_report = normalize_duckdb_warehouse_to_focus(warehouse._conn)
        parity_report = validate_cross_cloud_parity(warehouse._conn)
        if not parity_report.is_valid:
            raise ValueError(
                "Cross-cloud parity validation failed: " + "; ".join(parity_report.errors)
            )

    # Run dbt after closing Python's DuckDB connection so DuckDB file lock is released.
    dbt_run_summary = _invoke_dbt(["run"], dbt_dir=dbt_dir, db_path=db_path)
    dbt_test_summary = _invoke_dbt(["test"], dbt_dir=dbt_dir, db_path=db_path)

    with duckdb.connect(str(db_path), read_only=True) as conn:
        daily_mart_rows = int(
            conn.execute("SELECT COUNT(*) FROM mart_daily_account_service_spend;").fetchone()[0]
        )
        category_breakdown = [
            {
                "provider_name": str(r[0]),
                "service_category": str(r[1]),
                "line_item_count": int(r[2]),
                "total_billed_cost": float(r[3]),
                "total_effective_cost": float(r[4]),
                "commitment_discount_savings": float(r[5]),
            }
            for r in conn.execute(
                """
                SELECT
                    provider_name,
                    service_category,
                    SUM(line_item_count) AS line_items,
                    ROUND(SUM(total_billed_cost), 4) AS billed_cost,
                    ROUND(SUM(total_effective_cost), 4) AS effective_cost,
                    ROUND(SUM(commitment_discount_savings), 4) AS savings
                FROM mart_daily_account_service_spend
                GROUP BY provider_name, service_category
                ORDER BY effective_cost DESC;
                """
            ).fetchall()
        ]
        compute_parity_summary = [
            {
                "provider_name": str(r[0]),
                "service_name": str(r[1]),
                "service_category": str(r[2]),
                "consumed_unit": str(r[3]),
                "total_hours": float(r[4]),
                "total_effective_cost": float(r[5]),
                "avg_effective_hourly_rate": float(r[6]),
            }
            for r in conn.execute(
                """
                SELECT
                    provider_name,
                    service_name,
                    service_category,
                    consumed_unit,
                    ROUND(SUM(total_hours), 4) AS total_hours,
                    ROUND(SUM(total_effective_cost), 4) AS total_effective_cost,
                    ROUND(SUM(total_effective_cost) / NULLIF(SUM(total_hours), 0), 6) AS avg_rate
                FROM mart_cross_cloud_compute_parity
                GROUP BY provider_name, service_name, service_category, consumed_unit
                ORDER BY provider_name;
                """
            ).fetchall()
        ]

    payload: dict[str, Any] = {
        "focus_normalization": focus_report.to_dict(),
        "cross_cloud_parity": parity_report.to_dict(),
        "dbt_run": dbt_run_summary,
        "dbt_test": dbt_test_summary,
        "dbt_marts_summary": {
            "daily_account_service_spend_rows": daily_mart_rows,
            "service_category_breakdown": category_breakdown,
            "cross_cloud_compute_summary": compute_parity_summary,
        },
    }

    if summary_output is not None:
        summary_output.parent.mkdir(parents=True, exist_ok=True)
        summary_output.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return payload


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run FinOpsFlow Week 2 FOCUS 1.0 Normalization & dbt DuckDB Pipeline."
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=PROJECT_ROOT / "data" / "olap" / "finopsflow.duckdb",
    )
    parser.add_argument(
        "--dbt-dir",
        type=Path,
        default=PROJECT_ROOT / "dbt",
    )
    parser.add_argument(
        "--summary-output",
        type=Path,
        default=PROJECT_ROOT / "docs" / "week2_focus_dbt_summary.json",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    result = run_week2_pipeline(
        db_path=args.db_path,
        dbt_dir=args.dbt_dir,
        summary_output=args.summary_output,
    )
    print(json.dumps(result, indent=2))
