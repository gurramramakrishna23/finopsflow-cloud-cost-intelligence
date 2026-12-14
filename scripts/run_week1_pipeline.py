"""End-to-end Week 1 runner: generate mock AWS CUR & Azure billing -> Parquet -> DuckDB OLAP."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from modules.module_01_data_ingestion import (  # noqa: E402
    generate_mock_billing_datasets,
    ingest_csv_to_parquet,
)
from modules.module_02_olap_warehouse import (  # noqa: E402
    DuckDBConfig,
    FinOpsDuckDBWarehouse,
)


def run_week1_pipeline(
    *,
    aws_rows: int = 500_000,
    azure_rows: int = 500_000,
    chunk_size: int = 100_000,
    seed: int = 42,
    raw_dir: Path = PROJECT_ROOT / "data" / "raw",
    parquet_dir: Path = PROJECT_ROOT / "data" / "parquet",
    db_path: Path = PROJECT_ROOT / "data" / "olap" / "finopsflow.duckdb",
    benchmark_iterations: int = 3,
    summary_output: Path | None = None,
) -> dict[str, object]:
    """Execute the full Week 1 Billing Ingestion and DuckDB OLAP setup pipeline."""
    generated = generate_mock_billing_datasets(
        output_dir=raw_dir,
        aws_rows=aws_rows,
        azure_rows=azure_rows,
        chunk_size=chunk_size,
        seed=seed,
    )

    aws_report = ingest_csv_to_parquet(
        generated.aws_csv_path,
        source_format="aws_cur",
        output_dir=parquet_dir / "aws_cur",
        chunk_size=chunk_size,
        overwrite=True,
    )
    azure_report = ingest_csv_to_parquet(
        generated.azure_csv_path,
        source_format="azure_billing",
        output_dir=parquet_dir / "azure_billing",
        chunk_size=chunk_size,
        overwrite=True,
    )

    with FinOpsDuckDBWarehouse(DuckDBConfig(db_path=db_path)) as warehouse:
        registered_tables = warehouse.register_parquet_sources(
            aws_parquet_dir=parquet_dir / "aws_cur",
            azure_parquet_dir=parquet_dir / "azure_billing",
        )
        stats = warehouse.get_warehouse_stats()
        monthly_df = warehouse.query_monthly_spend_by_provider()
        top_services_df = warehouse.query_top_services(limit=6)
        benchmarks = warehouse.run_olap_benchmark(iterations=benchmark_iterations)

    payload: dict[str, object] = {
        "aws_parquet_ingestion": aws_report.to_dict(),
        "azure_parquet_ingestion": azure_report.to_dict(),
        "registered_tables": registered_tables,
        "warehouse_stats": stats,
        "monthly_provider_spend": monthly_df.to_dict(orient="records"),
        "top_services": top_services_df.to_dict(orient="records"),
        "benchmarks": [b.to_dict() for b in benchmarks],
    }

    if summary_output is not None:
        summary_output.parent.mkdir(parents=True, exist_ok=True)
        summary_output.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return payload


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run FinOpsFlow Week 1 Billing Ingestion & DuckDB OLAP setup."
    )
    parser.add_argument("--aws-rows", type=int, default=500_000)
    parser.add_argument("--azure-rows", type=int, default=500_000)
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--iterations", type=int, default=3)
    parser.add_argument(
        "--summary-output",
        type=Path,
        default=PROJECT_ROOT / "docs" / "week1_benchmark_summary.json",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    result = run_week1_pipeline(
        aws_rows=args.aws_rows,
        azure_rows=args.azure_rows,
        chunk_size=args.chunk_size,
        seed=args.seed,
        benchmark_iterations=args.iterations,
        summary_output=args.summary_output,
    )
    print(json.dumps(result, indent=2))
