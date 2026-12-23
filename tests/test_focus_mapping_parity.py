"""Cross-cloud FOCUS 1.0 schema alignment and parity edge-case tests."""

from __future__ import annotations

import duckdb
import pandas as pd
import pytest

from modules.module_01_data_ingestion import (
    ingest_chunks_to_parquet,
    iter_mock_aws_cur_chunks,
    iter_mock_azure_billing_chunks,
    load_csv,
)
from modules.module_02_olap_warehouse import DuckDBConfig, FinOpsDuckDBWarehouse
from modules.module_03_focus_normalization import (
    FOCUS_1_0_COLUMNS,
    build_aws_focus_select_sql,
    build_azure_focus_select_sql,
    map_service_taxonomy,
    normalize_aws_cur_df_to_focus,
    normalize_azure_billing_df_to_focus,
    normalize_duckdb_warehouse_to_focus,
    validate_cross_cloud_parity,
)


def test_pandas_and_duckdb_sql_produce_identical_focus_columns_and_values(tmp_path) -> None:
    aws_df = next(iter_mock_aws_cur_chunks(25, chunk_size=25, seed=77))
    azure_df = next(iter_mock_azure_billing_chunks(25, chunk_size=25, seed=77))

    aws_pandas = normalize_aws_cur_df_to_focus(aws_df)
    azure_pandas = normalize_azure_billing_df_to_focus(azure_df)

    # Prepare matching parquet-derived partition columns for DuckDB SQL projection
    aws_sql_input = aws_df.copy()
    aws_sql_input["usage_date"] = pd.to_datetime(
        aws_sql_input["lineItem/UsageStartDate"], utc=True
    ).dt.strftime("%Y-%m-%d")
    aws_sql_input["billing_month"] = pd.to_datetime(
        aws_sql_input["lineItem/UsageStartDate"], utc=True
    ).dt.strftime("%Y-%m")

    azure_sql_input = azure_df.copy()
    azure_sql_input["usage_date"] = pd.to_datetime(azure_sql_input["Date"]).dt.strftime(
        "%Y-%m-%d"
    )
    azure_sql_input["billing_month"] = pd.to_datetime(azure_sql_input["Date"]).dt.strftime(
        "%Y-%m"
    )

    with duckdb.connect(str(tmp_path / "sql_parity.duckdb")) as conn:
        conn.register("aws_cur_raw", aws_sql_input)
        conn.register("azure_billing_raw", azure_sql_input)
        aws_sql_df = conn.execute(build_aws_focus_select_sql("aws_cur_raw")).fetchdf()
        azure_sql_df = conn.execute(build_azure_focus_select_sql("azure_billing_raw")).fetchdf()

    assert list(aws_sql_df.columns) == list(FOCUS_1_0_COLUMNS)
    assert list(azure_sql_df.columns) == list(FOCUS_1_0_COLUMNS)
    assert aws_sql_df["BilledCost"].sum() == pytest.approx(aws_pandas["BilledCost"].sum(), abs=1e-4)
    assert aws_sql_df["EffectiveCost"].sum() == pytest.approx(
        aws_pandas["EffectiveCost"].sum(), abs=1e-4
    )
    assert azure_sql_df["ServiceCategory"].tolist() == azure_pandas["ServiceCategory"].tolist()
    assert aws_sql_df["ServiceCategory"].tolist() == aws_pandas["ServiceCategory"].tolist()
    assert azure_sql_df["ConsumedUnit"].tolist() == azure_pandas["ConsumedUnit"].tolist()


def test_cross_cloud_service_taxonomy_parity_across_workload_tiers() -> None:
    pairs = [
        (("AWS", "AmazonEC2", "Compute Instance"), ("Azure", "Virtual Machines", "D-Series v5")),
        (("AWS", "AmazonEKS", "Container Orchestration"), ("Azure", "Azure Kubernetes Service", "Control Plane")),
        (("AWS", "AmazonS3", "Storage"), ("Azure", "Storage", "Blob Storage")),
        (("AWS", "AmazonRDS", "Database"), ("Azure", "Azure SQL Database", "General Purpose")),
        (("AWS", "AmazonRedshift", "Analytics"), ("Azure", "Azure Databricks", "All-Purpose Compute")),
    ]
    for aws_args, azure_args in pairs:
        assert map_service_taxonomy(*aws_args) == map_service_taxonomy(*azure_args)


def test_parity_validator_single_cloud_warning_and_drift_detection(tmp_path) -> None:
    parquet_dir = tmp_path / "parquet"
    aws_chunks = list(iter_mock_aws_cur_chunks(60, chunk_size=60, seed=13))
    ingest_chunks_to_parquet(iter(aws_chunks), "aws_cur", parquet_dir / "aws_cur")

    db_path = tmp_path / "olap" / "single_cloud.duckdb"
    with FinOpsDuckDBWarehouse(DuckDBConfig(db_path=db_path, memory_limit="512MB", threads=2)) as wh:
        with pytest.raises(ValueError, match="does not exist"):
            validate_cross_cloud_parity(wh._conn)

        wh.register_parquet_sources(aws_parquet_dir=parquet_dir / "aws_cur")
        normalize_duckdb_warehouse_to_focus(wh._conn)

        # Single provider should validate reconciliation cleanly but warn about missing second cloud
        single_report = validate_cross_cloud_parity(wh._conn)
        assert single_report.is_valid is True
        assert single_report.compute_parity["providers_verified"] == ["AWS"]
        assert any("two-cloud comparison" in w for w in single_report.warnings)

        # Introducing deliberate cost drift into FOCUS table must fail reconciliation
        wh._conn.execute("UPDATE focus_cost_and_usage SET BilledCost = BilledCost + 25.0;")
        drift_report = validate_cross_cloud_parity(wh._conn, cost_tolerance=0.01)
        assert drift_report.is_valid is False
        assert any("reconciliation drift" in err.lower() for err in drift_report.errors)
