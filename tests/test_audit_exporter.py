"""Unit and integration tests for Module 01 data-quality audit summary exporter."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

from modules.module_01_data_ingestion import (
    FileAlreadyExistsError,
    UnsafeFilenameError,
    audit_and_export_csv,
    build_data_quality_audit,
    export_data_quality_audit,
)


def test_audit_canonical_cloud_billing_nulls_duplicates_and_provider_totals() -> None:
    df = pd.DataFrame(
        [
            {
                "Date": "2026-10-01",
                "Provider": "amazon web services",
                "Service": "EC2",
                "Service-Category": "Compute",
                "Resource-Id": "i-obf-001",
                "Region": "us-east-1",
                "Usage-Quantity": 20.0,
                "Usage-Unit": "Hrs",
                "Cost": 10.5,
                "Currency": "USD",
                "Environment": "production",
                "Project-Id": "proj-1",
            },
            {
                "Date": "2026-10-01",
                "Provider": "aws",
                "Service": "EC2",
                "Service-Category": "Compute",
                "Resource-Id": "i-obf-001",
                "Region": "us-east-1",
                "Usage-Quantity": 20.0,
                "Usage-Unit": "Hrs",
                "Cost": 10.5,
                "Currency": "USD",
                "Environment": "production",
                "Project-Id": "proj-1",
            },
            {
                "Date": "2026-10-02",
                "Provider": "Microsoft Azure",
                "Service": "Virtual Machines",
                "Service-Category": "Compute",
                "Resource-Id": "az-res-002",
                "Region": "eastus",
                "Usage-Quantity": 8.0,
                "Usage-Unit": "Hours",
                "Cost": 4.25,
                "Currency": "USD",
                "Environment": None,
                "Project-Id": "   ",
            },
        ]
    )

    report = build_data_quality_audit(df, dataset_type="cloud_billing")
    assert report.is_valid is True
    assert report.row_count == 3
    assert report.column_count == 12
    assert report.duplicate_count == 1
    assert report.null_counts["environment"] == 1
    assert report.null_counts["project_id"] == 1
    assert report.total_missing_cells == 2

    by_provider = {item["provider"]: item for item in report.provider_totals}
    assert set(by_provider) == {"AWS", "Azure"}
    assert by_provider["AWS"]["row_count"] == 2
    assert by_provider["AWS"]["total_cost"] == pytest.approx(21.0)
    assert by_provider["AWS"]["total_usage_quantity"] == pytest.approx(40.0)
    assert by_provider["AWS"]["currencies"] == ["USD"]
    assert by_provider["Azure"]["row_count"] == 1
    assert by_provider["Azure"]["total_cost"] == pytest.approx(4.25)

    md = report.to_markdown()
    assert "## Provider Totals" in md
    assert "| AWS | 2 | 21.0000 |" in md
    assert "streamlit" not in sys.modules


def test_audit_business_metrics_key_duplicates_and_nulls() -> None:
    df = pd.DataFrame(
        [
            {
                "date": "2026-10-01",
                "customers": 100,
                "transactions": 350,
                "revenue": 5000.0,
                "currency": "USD",
                "business_segment": "Enterprise",
            },
            {
                "date": "2026-10-01",
                "customers": 120,
                "transactions": 400,
                "revenue": 6200.0,
                "currency": "USD",
                "business_segment": "Enterprise",
            },
        ]
    )

    report = build_data_quality_audit(df, dataset_type="business_metrics")
    assert report.is_valid is True
    assert report.duplicate_count == 0
    assert report.duplicate_key_count == 1
    assert report.provider_totals == []
    assert report.total_missing_cells == 0


def test_audit_raw_sample_aws_and_azure_exports_and_dirty_cost_safety(tmp_path: Path) -> None:
    samples_dir = Path(__file__).resolve().parent.parent / "samples"
    aws_report, aws_json = audit_and_export_csv(
        samples_dir / "sample_aws_cur.csv",
        "aws_audit.json",
        dataset_type="aws_cur",
        output_dir=tmp_path / "audits",
    )
    assert aws_report.is_valid is True
    assert aws_report.row_count == 100
    assert aws_report.provider_totals[0]["provider"] == "AWS"
    assert aws_report.provider_totals[0]["row_count"] == 100
    assert aws_report.provider_totals[0]["total_cost"] > 0
    assert aws_json.is_file()

    az_report, az_md = audit_and_export_csv(
        samples_dir / "sample_azure_billing.csv",
        "azure_audit.md",
        dataset_type="azure_billing",
        output_dir=tmp_path / "audits",
    )
    assert az_report.is_valid is True
    assert az_report.row_count == 100
    assert az_report.provider_totals[0]["provider"] == "Azure"
    assert az_md.is_file()
    assert "# Data-Quality Audit Report (`azure_billing`)" in az_md.read_text(encoding="utf-8")

    # Corrupted raw export missing columns & containing unparseable cost must report cleanly without crashing
    dirty_aws = pd.DataFrame([{"lineItem/UnblendedCost": "not-a-number"}])
    dirty_report = build_data_quality_audit(dirty_aws, dataset_type="aws_cur")
    assert dirty_report.is_valid is False
    assert dirty_report.provider_totals[0]["total_cost"] == 0.0
    assert any("Missing required aws_cur column" in err for err in dirty_report.validation_errors)


def test_export_audit_safety_and_overwrite_guards(tmp_path: Path) -> None:
    df = pd.DataFrame(
        [
            {
                "date": "2026-10-01",
                "provider": "GCP",
                "service": "BigQuery",
                "service_category": "Analytics",
                "resource_id": "bq-1",
                "region": "us-central1",
                "usage_quantity": 100.0,
                "usage_unit": "GB",
                "cost": 1.5,
                "currency": "USD",
                "environment": "analytics",
                "project_id": "proj-1",
            }
        ]
    )
    report = build_data_quality_audit(df, dataset_type="cloud_billing")

    saved_json = export_data_quality_audit(
        report,
        "gcp_audit.json",
        output_dir=tmp_path,
        overwrite=False,
    )
    parsed = json.loads(saved_json.read_text(encoding="utf-8"))
    assert parsed["provider_totals"][0]["provider"] == "GCP"

    with pytest.raises(FileAlreadyExistsError):
        export_data_quality_audit(
            report,
            "gcp_audit.json",
            output_dir=tmp_path,
            overwrite=False,
        )

    for bad_name in ("../escape.json", "audit.exe", "CON.json"):
        with pytest.raises(UnsafeFilenameError):
            export_data_quality_audit(report, bad_name, output_dir=tmp_path)

    with pytest.raises(ValueError, match="Unsupported dataset_type"):
        build_data_quality_audit(df, dataset_type="unknown_type")  # type: ignore[arg-type]
