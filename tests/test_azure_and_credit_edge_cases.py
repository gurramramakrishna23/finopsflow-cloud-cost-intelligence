"""Edge-case tests for Azure currency/tag variants and negative credits/refunds."""

from __future__ import annotations

import sys

import duckdb
import pandas as pd
import pytest

from modules.module_01_data_ingestion import (
    build_data_quality_audit,
    validate_billing_data,
)
from modules.module_03_focus_normalization import (
    build_azure_focus_select_sql,
    normalize_aws_cur_df_to_focus,
    normalize_azure_billing_df_to_focus,
    normalize_charge_category,
    normalize_currency_code,
    validate_focus_dataframe,
)


def _azure_variant_rows() -> pd.DataFrame:
    """Create Azure billing records spanning currency, tag casing, and malformed tag variants."""
    return pd.DataFrame(
        [
            {
                "BillingRecordId": "az-var-001",
                "SubscriptionId": "az-sub-1",
                "SubscriptionName": "FinOps-EUR",
                "BillingPeriodStartDate": "2026-10-01",
                "Date": "2026-10-05",
                "MeterCategory": "Virtual Machines",
                "MeterSubCategory": "D-Series v5",
                "ResourceId": "az-res-001",
                "ResourceLocation": "westeurope",
                "Quantity": 12.0,
                "UnitOfMeasure": "Hours",
                "CostInBillingCurrency": 25.50,
                "BillingCurrency": " eur ",
                "PricingModel": "OnDemand",
                "Tags": '{"Environment":"production","Project":"proj-eu"}',
            },
            {
                "BillingRecordId": "az-var-002",
                "SubscriptionId": "az-sub-2",
                "SubscriptionName": "FinOps-INR",
                "BillingPeriodStartDate": "2026-10-01",
                "Date": "2026-10-06",
                "MeterCategory": "Storage",
                "MeterSubCategory": "Blob Storage",
                "ResourceId": "az-res-002",
                "ResourceLocation": "centralindia",
                "Quantity": 500.0,
                "UnitOfMeasure": "GB",
                "CostInBillingCurrency": 820.00,
                "BillingCurrency": "inr",
                "PricingModel": "Reservation",
                "Tags": {"environment": "analytics", "project_id": "proj-in"},
            },
            {
                "BillingRecordId": "az-var-003",
                "SubscriptionId": "az-sub-3",
                "SubscriptionName": "FinOps-Malformed",
                "BillingPeriodStartDate": "2026-10-01",
                "Date": "2026-10-07",
                "MeterCategory": "Bandwidth",
                "MeterSubCategory": "Data Transfer",
                "ResourceId": "az-res-003",
                "ResourceLocation": "eastus",
                "Quantity": 40.0,
                "UnitOfMeasure": "GB",
                "CostInBillingCurrency": 3.48,
                "BillingCurrency": None,
                "PricingModel": "Spot",
                "Tags": "{malformed-json",
            },
            {
                "BillingRecordId": "az-var-004",
                "SubscriptionId": "az-sub-4",
                "SubscriptionName": "FinOps-NonDict",
                "BillingPeriodStartDate": "2026-10-01",
                "Date": "2026-10-08",
                "MeterCategory": "Azure SQL Database",
                "MeterSubCategory": "General Purpose",
                "ResourceId": "az-res-004",
                "ResourceLocation": "westus2",
                "Quantity": 8.0,
                "UnitOfMeasure": "Hours",
                "CostInBillingCurrency": 4.08,
                "BillingCurrency": "  ",
                "PricingModel": "SavingsPlan",
                "Tags": '["not", "a", "dict"]',
            },
        ]
    )


def test_azure_currency_and_tag_variants_in_pandas_and_audit() -> None:
    assert normalize_currency_code(" eur ") == "EUR"
    assert normalize_currency_code("inr") == "INR"
    assert normalize_currency_code(None) == "USD"
    assert normalize_currency_code("   ") == "USD"

    raw_df = _azure_variant_rows()
    focus_df = normalize_azure_billing_df_to_focus(raw_df)

    assert focus_df["BillingCurrency"].tolist() == ["EUR", "INR", "USD", "USD"]
    assert focus_df["Environment"].tolist() == ["production", "analytics", "unassigned", "unassigned"]
    assert focus_df["ProjectId"].tolist() == ["proj-eu", "proj-in", "unassigned", "unassigned"]
    assert focus_df["PricingCategory"].tolist() == ["Standard", "Committed", "Dynamic", "Committed"]

    validation = validate_focus_dataframe(focus_df)
    assert validation.is_valid is True

    # Audit exporter normalizes lowercase/padded currencies consistently
    audit = build_data_quality_audit(raw_df, dataset_type="azure_billing")
    assert audit.is_valid is True
    assert audit.provider_totals[0]["currencies"] == ["EUR", "INR"]


def test_azure_sql_safe_json_tag_and_currency_normalization() -> None:
    raw_df = _azure_variant_rows()
    raw_df["Tags"] = raw_df["Tags"].map(
        lambda val: f'{{"environment":"{val["environment"]}","project_id":"{val["project_id"]}"}}'
        if isinstance(val, dict)
        else val
    )
    raw_df["usage_date"] = raw_df["Date"]
    raw_df["billing_month"] = "2026-10"

    with duckdb.connect(":memory:") as conn:
        conn.register("azure_billing_raw", raw_df)
        sql = build_azure_focus_select_sql("azure_billing_raw")
        result = conn.execute(sql).fetchdf()

    assert result["BillingCurrency"].tolist() == ["EUR", "INR", "USD", "USD"]
    assert result["Environment"].tolist() == ["production", "analytics", "unassigned", "unassigned"]
    assert result["ProjectId"].tolist() == ["proj-eu", "proj-in", "unassigned", "unassigned"]
    assert "streamlit" not in sys.modules


def test_negative_credits_and_refunds_focus_vs_usage_validation() -> None:
    assert normalize_charge_category("AWS", "Credit") == "Credit"
    assert normalize_charge_category("AWS", "Refund") == "Credit"
    assert normalize_charge_category("Azure", "Credit") == "Credit"
    assert normalize_charge_category("Azure", "Refund") == "Credit"
    assert normalize_charge_category("Azure", "Adjustment") == "Adjustment"

    aws_credit_df = pd.DataFrame(
        [
            {
                "identity/LineItemId": "cur-credit-001",
                "bill/BillingPeriodStartDate": "2026-10-01T00:00:00Z",
                "bill/PayerAccountId": "aws-acct-1",
                "lineItem/UsageAccountId": "aws-acct-1",
                "lineItem/UsageStartDate": "2026-10-12T00:00:00Z",
                "lineItem/LineItemType": "Credit",
                "lineItem/ProductCode": "AmazonEC2",
                "product/ProductFamily": "Compute Instance",
                "lineItem/ResourceId": "i-obf-credit-1",
                "product/region": "us-east-1",
                "lineItem/UsageAmount": 0.0,
                "pricing/unit": "Hrs",
                "lineItem/UnblendedCost": -50.0,
                "lineItem/BlendedCost": -50.0,
                "lineItem/CurrencyCode": "usd",
            },
            {
                "identity/LineItemId": "cur-refund-002",
                "bill/BillingPeriodStartDate": "2026-10-01T00:00:00Z",
                "bill/PayerAccountId": "aws-acct-1",
                "lineItem/UsageAccountId": "aws-acct-1",
                "lineItem/UsageStartDate": "2026-10-13T00:00:00Z",
                "lineItem/LineItemType": "Refund",
                "lineItem/ProductCode": "AmazonS3",
                "product/ProductFamily": "Storage",
                "lineItem/ResourceId": "i-obf-refund-2",
                "product/region": "us-east-1",
                "lineItem/UsageAmount": 0.0,
                "pricing/unit": "GB-Mo",
                "lineItem/UnblendedCost": -12.5,
                "lineItem/BlendedCost": -12.5,
                "lineItem/CurrencyCode": "USD",
            },
        ]
    )

    focus_credits = normalize_aws_cur_df_to_focus(aws_credit_df)
    assert focus_credits["ChargeCategory"].tolist() == ["Credit", "Credit"]
    assert focus_credits["BillingCurrency"].tolist() == ["USD", "USD"]

    credit_report = validate_focus_dataframe(focus_credits)
    assert credit_report.is_valid is True
    assert any("negative cost offsets" in warn for warn in credit_report.warnings)

    # Usage rows with negative BilledCost or EffectiveCost must still fail validation
    usage_negative = focus_credits.copy()
    usage_negative.loc[0, "ChargeCategory"] = "Usage"
    usage_report = validate_focus_dataframe(usage_negative)
    assert usage_report.is_valid is False
    assert any("outside Credit/Adjustment" in err for err in usage_report.errors)

    # Canonical Module 01 billing validation strictly rejects negative cost and warns on negative usage
    canonical_neg = pd.DataFrame(
        [
            {
                "date": "2026-10-12",
                "provider": "Azure",
                "service": "Virtual Machines",
                "service_category": "Compute",
                "resource_id": "az-res-refund",
                "region": "eastus",
                "usage_quantity": -2.0,
                "usage_unit": "Hours",
                "cost": -15.0,
                "currency": "EUR",
                "environment": "production",
                "project_id": "proj-1",
            }
        ]
    )
    canonical_res = validate_billing_data(canonical_neg)
    assert canonical_res.is_valid is False
    assert canonical_res.summary["negative_error_indices"] == {"cost": [0]}
    assert canonical_res.summary["negative_warning_indices"] == {"usage_quantity": [0]}
