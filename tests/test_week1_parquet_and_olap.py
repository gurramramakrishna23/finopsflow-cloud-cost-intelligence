"""Unit and integration tests for Week 1 Parquet ingestion and DuckDB OLAP setup."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from modules.module_01_data_ingestion import (
    AWS_CUR_REQUIRED_COLUMNS,
    AZURE_BILLING_REQUIRED_COLUMNS,
    CSVEmptyError,
    CSVLoadError,
    generate_mock_billing_datasets,
    ingest_chunks_to_parquet,
    ingest_csv_to_parquet,
    iter_mock_aws_cur_chunks,
    iter_mock_azure_billing_chunks,
)
from modules.module_02_olap_warehouse import (
    DuckDBConfig,
    ExplainAnalyzeReport,
    FinOpsDuckDBWarehouse,
    PruningVerificationResult,
)
from scripts.run_week1_pipeline import compute_storage_metrics, run_week1_pipeline


def test_mock_generators_produce_valid_obfuscated_schemas() -> None:
    aws_chunks = list(iter_mock_aws_cur_chunks(120, chunk_size=50, seed=7))
    assert len(aws_chunks) == 3
    aws_df = pd.concat(aws_chunks, ignore_index=True)
    assert len(aws_df) == 120
    assert set(AWS_CUR_REQUIRED_COLUMNS).issubset(aws_df.columns)
    assert aws_df["lineItem/UsageAccountId"].str.startswith("aws-acct-").all()
    assert aws_df["lineItem/ResourceId"].str.startswith("i-obf-").all()
    assert (aws_df["lineItem/UnblendedCost"] >= 0).all()

    azure_chunks = list(iter_mock_azure_billing_chunks(120, chunk_size=50, seed=7))
    assert len(azure_chunks) == 3
    azure_df = pd.concat(azure_chunks, ignore_index=True)
    assert len(azure_df) == 120
    assert set(AZURE_BILLING_REQUIRED_COLUMNS).issubset(azure_df.columns)
    assert azure_df["SubscriptionId"].str.startswith("az-sub-").all()
    assert azure_df["ResourceId"].str.startswith("az-res-").all()
    assert (azure_df["CostInBillingCurrency"] >= 0).all()


def test_ingest_mock_csvs_to_partitioned_parquet(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    parquet_dir = tmp_path / "parquet"

    generated = generate_mock_billing_datasets(
        output_dir=raw_dir,
        aws_rows=300,
        azure_rows=250,
        chunk_size=125,
        seed=11,
    )
    assert generated.aws_csv_path.is_file()
    assert generated.azure_csv_path.is_file()

    aws_report = ingest_csv_to_parquet(
        generated.aws_csv_path,
        source_format="aws_cur",
        output_dir=parquet_dir / "aws_cur",
        chunk_size=125,
    )
    azure_report = ingest_csv_to_parquet(
        generated.azure_csv_path,
        source_format="azure_billing",
        output_dir=parquet_dir / "azure_billing",
        chunk_size=125,
    )

    assert aws_report.rows_ingested == 300
    assert aws_report.chunks_processed == 3
    assert len(aws_report.files_written) >= 1
    assert all(p.suffix == ".parquet" for p in aws_report.files_written)
    assert aws_report.total_bytes > 0

    assert azure_report.rows_ingested == 250
    assert azure_report.chunks_processed == 2
    assert len(azure_report.billing_months) >= 1

    # Verify Parquet row count matches ingested rows cleanly
    read_back = pq.read_table(parquet_dir / "aws_cur").to_pandas()
    assert len(read_back) == 300


def test_ingest_canonical_cloud_billing_csv_to_parquet(tmp_path: Path) -> None:
    csv_path = tmp_path / "canonical.csv"
    pd.DataFrame(
        [
            {
                "date": "2026-10-01",
                "provider": "amazon web services",
                "service": "EC2",
                "service_category": "Compute",
                "resource_id": "i-obf-001",
                "region": "us-east-1",
                "usage_quantity": 10.0,
                "usage_unit": "Hrs",
                "cost": 1.25,
                "currency": "USD",
                "environment": "production",
                "project_id": "proj-1",
            },
            {
                "date": "2026-11-05",
                "provider": "Microsoft Azure",
                "service": "Virtual Machines",
                "service_category": "Compute",
                "resource_id": "az-res-002",
                "region": "eastus",
                "usage_quantity": 5.0,
                "usage_unit": "Hours",
                "cost": 2.50,
                "currency": "USD",
                "environment": "staging",
                "project_id": "proj-2",
            },
        ]
    ).to_csv(csv_path, index=False)

    report = ingest_csv_to_parquet(
        csv_path,
        source_format="cloud_billing",
        output_dir=tmp_path / "parquet" / "canonical",
    )
    assert report.rows_ingested == 2
    assert report.billing_months == ["2026-10", "2026-11"]


def test_parquet_ingestion_error_handling(tmp_path: Path) -> None:
    with pytest.raises(CSVLoadError):
        ingest_csv_to_parquet(
            tmp_path / "missing.csv",
            source_format="aws_cur",
            output_dir=tmp_path / "out",
        )

    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("", encoding="utf-8")
    with pytest.raises(CSVEmptyError):
        ingest_csv_to_parquet(
            empty_csv,
            source_format="azure_billing",
            output_dir=tmp_path / "out",
        )

    bad_cols_csv = tmp_path / "bad_cols.csv"
    pd.DataFrame([{"foo": 1, "bar": 2}]).to_csv(bad_cols_csv, index=False)
    with pytest.raises(ValueError, match="Missing required aws_cur column"):
        ingest_csv_to_parquet(
            bad_cols_csv,
            source_format="aws_cur",
            output_dir=tmp_path / "out",
        )

    # overwrite=False must block writing into a non-empty directory
    chunk = next(iter_mock_aws_cur_chunks(10, chunk_size=10, seed=1))
    out_dir = tmp_path / "no_overwrite"
    ingest_chunks_to_parquet(iter([chunk]), "aws_cur", out_dir, overwrite=True)
    with pytest.raises(FileExistsError):
        ingest_chunks_to_parquet(iter([chunk]), "aws_cur", out_dir, overwrite=False)


def test_duckdb_olap_warehouse_setup_and_queries(tmp_path: Path) -> None:
    parquet_dir = tmp_path / "parquet"
    aws_chunks = list(iter_mock_aws_cur_chunks(400, chunk_size=200, seed=21))
    azure_chunks = list(iter_mock_azure_billing_chunks(350, chunk_size=175, seed=21))

    expected_aws_cost = sum(float(c["lineItem/UnblendedCost"].sum()) for c in aws_chunks)
    expected_azure_cost = sum(
        float(c["CostInBillingCurrency"].sum()) for c in azure_chunks
    )

    ingest_chunks_to_parquet(iter(aws_chunks), "aws_cur", parquet_dir / "aws_cur")
    ingest_chunks_to_parquet(
        iter(azure_chunks), "azure_billing", parquet_dir / "azure_billing"
    )

    db_path = tmp_path / "olap" / "finopsflow.duckdb"
    config = DuckDBConfig(db_path=db_path, memory_limit="512MB", threads=2)

    with FinOpsDuckDBWarehouse(config) as warehouse:
        tables = warehouse.register_parquet_sources(
            aws_parquet_dir=parquet_dir / "aws_cur",
            azure_parquet_dir=parquet_dir / "azure_billing",
        )
        assert tables == ["aws_cur_raw", "azure_billing_raw", "unified_billing_staging"]

        stats = warehouse.get_warehouse_stats()
        assert stats["total_rows"] == 750
        assert stats["provider_count"] == 2
        assert stats["total_billed_cost"] == pytest.approx(
            expected_aws_cost + expected_azure_cost, abs=0.05
        )

        monthly_df = warehouse.query_monthly_spend_by_provider()
        assert not monthly_df.empty
        assert set(monthly_df["provider"]) == {"AWS", "Azure"}
        assert int(monthly_df["line_item_count"].sum()) == 750

        top_services_df = warehouse.query_top_services(limit=5)
        assert len(top_services_df) == 5

        benchmarks = warehouse.run_olap_benchmark(iterations=2)
        assert len(benchmarks) == 3
        assert all(b.avg_ms >= 0.0 and b.result_rows > 0 for b in benchmarks)


def test_end_to_end_week1_pipeline_smoke(tmp_path: Path) -> None:
    summary_path = tmp_path / "week1_summary.json"
    summary = run_week1_pipeline(
        aws_rows=600,
        azure_rows=600,
        chunk_size=300,
        seed=99,
        raw_dir=tmp_path / "raw",
        parquet_dir=tmp_path / "parquet",
        db_path=tmp_path / "olap" / "finopsflow.duckdb",
        benchmark_iterations=2,
        summary_output=summary_path,
    )

    assert summary_path.is_file()
    loaded = json.loads(summary_path.read_text(encoding="utf-8"))
    assert loaded["warehouse_stats"]["total_rows"] == 1200
    assert loaded["aws_parquet_ingestion"]["rows_ingested"] == 600
    assert loaded["azure_parquet_ingestion"]["rows_ingested"] == 600
    assert len(loaded["benchmarks"]) == 3
    assert len(loaded["pruning_verification"]) == 3

    storage = loaded["storage_metrics"]
    assert storage["summary"]["total_csv_bytes"] > storage["summary"]["total_parquet_bytes"] > 0
    assert storage["summary"]["duckdb_bytes"] > 0
    assert storage["total_csv_vs_parquet"]["compression_ratio"] > 1.0
    assert storage["total_csv_vs_parquet"]["space_savings_pct"] > 0.0
    assert "streamlit" not in sys.modules


def test_explain_analyze_and_parquet_partition_pruning(tmp_path: Path) -> None:
    parquet_dir = tmp_path / "parquet"
    aws_chunks = list(iter_mock_aws_cur_chunks(600, chunk_size=300, seed=31))
    azure_chunks = list(iter_mock_azure_billing_chunks(600, chunk_size=300, seed=31))

    ingest_chunks_to_parquet(iter(aws_chunks), "aws_cur", parquet_dir / "aws_cur")
    ingest_chunks_to_parquet(
        iter(azure_chunks), "azure_billing", parquet_dir / "azure_billing"
    )

    config = DuckDBConfig(
        db_path=tmp_path / "olap" / "finopsflow.duckdb",
        memory_limit="512MB",
        threads=2,
    )

    with FinOpsDuckDBWarehouse(config) as warehouse:
        warehouse.register_parquet_sources(
            aws_parquet_dir=parquet_dir / "aws_cur",
            azure_parquet_dir=parquet_dir / "azure_billing",
        )

        parquet_report = warehouse.explain_analyze(
            "SELECT COUNT(*) FROM aws_cur_parquet_vw WHERE billing_month = '2026-10';"
        )
        assert isinstance(parquet_report, ExplainAnalyzeReport)
        assert parquet_report.latency_ms >= 0.0
        assert parquet_report.plan_text != ""
        assert len(parquet_report.table_scans) == 1
        assert parquet_report.total_files_available == 6
        assert parquet_report.total_files_scanned == 2
        assert parquet_report.table_scans[0].file_filters is not None
        assert "2026-10" in parquet_report.table_scans[0].file_filters
        assert parquet_report.to_dict()["total_files_scanned"] == 2

        aws_pruning = warehouse.verify_pruning("aws_cur_parquet_vw", billing_month="2026-10")
        azure_pruning = warehouse.verify_pruning(
            "azure_billing_parquet_vw", billing_month="2026-09"
        )
        assert isinstance(aws_pruning, PruningVerificationResult)
        assert aws_pruning.partition_or_row_group_pruned is True
        assert aws_pruning.files_scanned == 2
        assert aws_pruning.total_files == 6
        assert aws_pruning.file_reduction_ratio == pytest.approx(4 / 6, abs=0.001)
        assert azure_pruning.partition_or_row_group_pruned is True
        assert azure_pruning.to_dict()["target_name"] == "azure_billing_parquet_vw"

        table_report = warehouse.explain_analyze(
            "SELECT SUM(effective_cost) FROM unified_billing_staging WHERE billing_month = '2026-10'",
            include_text=False,
        )
        assert table_report.plan_text == ""
        assert len(table_report.table_scans) == 1
        assert table_report.table_scans[0].pushdown_filters is not None
        assert "2026-10" in table_report.table_scans[0].pushdown_filters


def test_query_profiler_input_validation(tmp_path: Path) -> None:
    parquet_dir = tmp_path / "parquet"
    aws_chunks = list(iter_mock_aws_cur_chunks(100, chunk_size=100, seed=5))
    ingest_chunks_to_parquet(iter(aws_chunks), "aws_cur", parquet_dir / "aws_cur")

    with FinOpsDuckDBWarehouse(
        DuckDBConfig(db_path=tmp_path / "olap" / "test.duckdb")
    ) as warehouse:
        warehouse.register_parquet_sources(aws_parquet_dir=parquet_dir / "aws_cur")

        with pytest.raises(ValueError, match="cannot be empty"):
            warehouse.explain_analyze("   ; ")

        with pytest.raises(ValueError, match="Unsupported pruning target"):
            warehouse.verify_pruning("unknown_table", billing_month="2026-10")

        with pytest.raises(ValueError, match="Invalid billing_month"):
            warehouse.verify_pruning("aws_cur_parquet_vw", billing_month="2026/10")


def test_compute_storage_metrics_and_zero_guards(tmp_path: Path) -> None:
    aws_csv = tmp_path / "aws.csv"
    azure_csv = tmp_path / "azure.csv"
    duckdb_file = tmp_path / "warehouse.duckdb"

    aws_csv.write_bytes(b"a" * 10_000)
    azure_csv.write_bytes(b"b" * 10_000)
    duckdb_file.write_bytes(b"c" * 5_000)

    metrics = compute_storage_metrics(
        aws_csv_path=aws_csv,
        azure_csv_path=azure_csv,
        aws_parquet_bytes=2_000,
        azure_parquet_bytes=2_500,
        duckdb_path=duckdb_file,
    )
    assert metrics["aws_csv_vs_parquet"]["compression_ratio"] == 5.0
    assert metrics["aws_csv_vs_parquet"]["space_savings_pct"] == 80.0
    assert metrics["total_csv_vs_parquet"]["compression_ratio"] == pytest.approx(4.444, abs=0.001)
    assert metrics["total_csv_vs_duckdb"]["compression_ratio"] == 4.0
    assert metrics["total_csv_vs_duckdb"]["space_savings_pct"] == 75.0

    # Zero-byte or missing files must never fail with ZeroDivisionError
    missing_metrics = compute_storage_metrics(
        aws_csv_path=tmp_path / "missing_aws.csv",
        azure_csv_path=tmp_path / "missing_azure.csv",
        aws_parquet_bytes=0,
        azure_parquet_bytes=0,
        duckdb_path=tmp_path / "missing.duckdb",
    )
    assert missing_metrics["total_csv_vs_parquet"]["compression_ratio"] == 0.0
    assert missing_metrics["total_csv_vs_duckdb"]["space_savings_pct"] == 0.0
