"""Unit and integration tests for Week 2 FOCUS 1.0 normalization and dbt models."""

from __future__ import annotations

import json
import sys
from pathlib import Path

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
    map_service_taxonomy,
    normalize_aws_cur_df_to_focus,
    normalize_azure_billing_df_to_focus,
    normalize_charge_category,
    normalize_consumed_unit,
    normalize_duckdb_warehouse_to_focus,
    normalize_pricing_category,
    normalize_region_name,
    validate_cross_cloud_parity,
    validate_focus_dataframe,
)
from scripts.run_week2_pipeline import run_week2_pipeline

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def test_focus_taxonomy_and_unit_mappings() -> None:
    # AWS EC2 and Azure Virtual Machines must unify under Compute / Virtual Machine
    assert map_service_taxonomy("AWS", "AmazonEC2", "Compute Instance") == (
        "Compute",
        "Virtual Machine",
    )
    assert map_service_taxonomy("Azure", "Virtual Machines", "D-Series v5") == (
        "Compute",
        "Virtual Machine",
    )
    assert map_service_taxonomy("AWS", "AmazonRDS", "Database") == (
        "Databases",
        "Managed Relational Database",
    )
    assert map_service_taxonomy("Azure", "Azure SQL Database", "General Purpose") == (
        "Databases",
        "Managed Relational Database",
    )
    assert map_service_taxonomy("Azure", "Bandwidth", "Data Transfer") == (
        "Networking",
        "Data Transfer",
    )

    assert normalize_consumed_unit("Hrs") == "Hours"
    assert normalize_consumed_unit("Hours") == "Hours"
    assert normalize_consumed_unit("GB-Mo") == "GB-Months"
    assert normalize_region_name("us-east-1") == "US East (N. Virginia)"
    assert normalize_region_name("eastus") == "East US"

    assert normalize_charge_category("AWS", "SavingsPlanCoveredUsage") == "Usage"
    assert normalize_pricing_category("AWS", "SavingsPlanCoveredUsage") == "Committed"
    assert normalize_pricing_category("Azure", "Reservation") == "Committed"
    assert normalize_pricing_category("Azure", "OnDemand") == "Standard"


def test_sample_csvs_normalize_to_valid_focus_dataframes() -> None:
    aws_sample = load_csv(PROJECT_ROOT / "samples" / "sample_aws_cur.csv")
    azure_sample = load_csv(PROJECT_ROOT / "samples" / "sample_azure_billing.csv")

    aws_focus = normalize_aws_cur_df_to_focus(aws_sample)
    azure_focus = normalize_azure_billing_df_to_focus(azure_sample)

    assert list(aws_focus.columns) == list(FOCUS_1_0_COLUMNS)
    assert list(azure_focus.columns) == list(FOCUS_1_0_COLUMNS)

    combined = pd.concat([aws_focus, azure_focus], ignore_index=True)
    report = validate_focus_dataframe(combined)
    assert report.is_valid is True
    assert report.errors == []
    assert report.row_count == len(aws_sample) + len(azure_sample)
    assert set(combined["ProviderName"]) == {"AWS", "Azure"}

    # Verify EC2 and Azure VMs share uniform FOCUS Compute & Hours attributes
    ec2_rows = combined[(combined["ProviderName"] == "AWS") & (combined["ServiceName"] == "AmazonEC2")]
    vm_rows = combined[
        (combined["ProviderName"] == "Azure") & (combined["ServiceName"] == "Virtual Machines")
    ]
    assert not ec2_rows.empty and not vm_rows.empty
    assert (ec2_rows["ServiceCategory"] == "Compute").all()
    assert (vm_rows["ServiceCategory"] == "Compute").all()
    assert (ec2_rows["ConsumedUnit"] == "Hours").all()
    assert (vm_rows["ConsumedUnit"] == "Hours").all()


def test_focus_dataframe_validation_catches_bad_records() -> None:
    aws_df = next(iter_mock_aws_cur_chunks(10, chunk_size=10, seed=5))
    focus_df = normalize_aws_cur_df_to_focus(aws_df)

    bad_df = focus_df.copy()
    bad_df.loc[0, "BilledCost"] = -5.0
    bad_df.loc[1, "ChargeId"] = bad_df.loc[0, "ChargeId"]  # duplicate ID
    bad_df.loc[2, "ServiceCategory"] = "InvalidCategory"

    report = validate_focus_dataframe(bad_df)
    assert report.is_valid is False
    assert any("negative" in err.lower() for err in report.errors)
    assert any("duplicate" in err.lower() for err in report.errors)
    assert any("servicecategory" in err.lower() for err in report.errors)


def test_duckdb_focus_normalization_and_parity_validation(tmp_path: Path) -> None:
    parquet_dir = tmp_path / "parquet"
    aws_chunks = list(iter_mock_aws_cur_chunks(240, chunk_size=120, seed=17))
    azure_chunks = list(iter_mock_azure_billing_chunks(240, chunk_size=120, seed=17))

    ingest_chunks_to_parquet(iter(aws_chunks), "aws_cur", parquet_dir / "aws_cur")
    ingest_chunks_to_parquet(iter(azure_chunks), "azure_billing", parquet_dir / "azure_billing")

    db_path = tmp_path / "olap" / "finopsflow.duckdb"
    with FinOpsDuckDBWarehouse(DuckDBConfig(db_path=db_path, memory_limit="512MB", threads=2)) as wh:
        wh.register_parquet_sources(
            aws_parquet_dir=parquet_dir / "aws_cur",
            azure_parquet_dir=parquet_dir / "azure_billing",
        )
        focus_report = normalize_duckdb_warehouse_to_focus(wh._conn)
        assert focus_report.total_rows == 480
        assert focus_report.aws_rows == 240
        assert focus_report.azure_rows == 240
        assert "Compute" in focus_report.service_categories

        parity = validate_cross_cloud_parity(wh._conn)
        assert parity.is_valid is True
        assert parity.errors == []
        assert parity.reconciliation["billed_cost_diff"] <= 0.01
        assert parity.reconciliation["effective_cost_diff"] <= 0.01
        assert parity.compute_parity["providers_verified"] == ["AWS", "Azure"]
        assert parity.compute_parity["uniform_service_category"] is True
        assert parity.compute_parity["uniform_service_subcategory"] is True
        assert parity.compute_parity["uniform_consumed_unit"] is True


def test_week2_pipeline_and_dbt_models_end_to_end(tmp_path: Path) -> None:
    parquet_dir = tmp_path / "parquet"
    aws_chunks = list(iter_mock_aws_cur_chunks(300, chunk_size=150, seed=31))
    azure_chunks = list(iter_mock_azure_billing_chunks(300, chunk_size=150, seed=31))

    ingest_chunks_to_parquet(iter(aws_chunks), "aws_cur", parquet_dir / "aws_cur")
    ingest_chunks_to_parquet(iter(azure_chunks), "azure_billing", parquet_dir / "azure_billing")

    db_path = tmp_path / "olap" / "finopsflow.duckdb"
    summary_path = tmp_path / "week2_summary.json"

    summary = run_week2_pipeline(
        db_path=db_path,
        dbt_dir=PROJECT_ROOT / "dbt",
        aws_parquet_dir=parquet_dir / "aws_cur",
        azure_parquet_dir=parquet_dir / "azure_billing",
        summary_output=summary_path,
    )

    assert summary_path.is_file()
    loaded = json.loads(summary_path.read_text(encoding="utf-8"))
    assert loaded["focus_normalization"]["total_rows"] == 600
    assert loaded["cross_cloud_parity"]["is_valid"] is True
    assert loaded["dbt_run"]["success"] is True
    assert loaded["dbt_run"]["node_count"] == 5
    assert loaded["dbt_test"]["success"] is True
    assert loaded["dbt_test"]["node_count"] == 47
    assert loaded["dbt_marts_summary"]["daily_account_service_spend_rows"] > 0

    with duckdb.connect(str(db_path), read_only=True) as conn:
        fact_count = conn.execute("SELECT COUNT(*) FROM fct_focus_cost_and_usage;").fetchone()[0]
        assert fact_count == 600
        mart_cats = {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT service_category FROM mart_daily_account_service_spend;"
            ).fetchall()
        }
        assert {"Compute", "Storage", "Databases", "Analytics", "Networking"}.issubset(mart_cats)
        parity_providers = {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT provider_name FROM mart_cross_cloud_compute_parity;"
            ).fetchall()
        }
        assert parity_providers == {"AWS", "Azure"}
        assert "streamlit" not in sys.modules
