"""Unit and integration tests for Module 01 – Data Ingestion."""

from __future__ import annotations

import io
from pathlib import Path

import pandas as pd
import pytest

from modules.module_01_data_ingestion import (
    CSVEmptyError,
    CSVLoadError,
    CSVMalformedError,
    FileAlreadyExistsError,
    FileHandlerError,
    UnsafeFilenameError,
    find_duplicate_records,
    find_unknown_providers,
    ingest_csv,
    load_csv,
    load_ingestion_datasets,
    load_raw_csv,
    normalize_column_name,
    normalize_columns,
    normalize_dataframe,
    normalize_provider_name,
    normalize_providers,
    save_validated_csv,
    validate_billing_data,
    validate_business_metrics,
    validate_safe_filename,
)


def _sample_billing_df() -> pd.DataFrame:
    """Return a valid cloud billing sample DataFrame."""
    return pd.DataFrame(
        [
            {
                "date": "2026-01-01",
                "provider": "AWS",
                "service": "EC2",
                "service_category": "Compute",
                "resource_id": "i-0123456789abcdef0",
                "region": "us-east-1",
                "usage_quantity": 24.0,
                "usage_unit": "Hrs",
                "cost": 12.50,
                "currency": "USD",
                "environment": "production",
                "project_id": "proj-core",
            },
            {
                "date": "2026-01-02",
                "provider": "Azure",
                "service": "Virtual Machines",
                "service_category": "Compute",
                "resource_id": "vm-prod-01",
                "region": "eastus",
                "usage_quantity": 10.0,
                "usage_unit": "Hours",
                "cost": 8.75,
                "currency": "USD",
                "environment": "staging",
                "project_id": "proj-web",
            },
            {
                "date": "2026-01-03",
                "provider": "GCP",
                "service": "BigQuery",
                "service_category": "Analytics",
                "resource_id": "bq-dataset-01",
                "region": "us-central1",
                "usage_quantity": 500.0,
                "usage_unit": "GB",
                "cost": 2.50,
                "currency": "USD",
                "environment": "analytics",
                "project_id": "proj-data",
            },
        ]
    )


def _sample_business_metrics_df() -> pd.DataFrame:
    """Return a valid business metrics sample DataFrame."""
    return pd.DataFrame(
        [
            {
                "date": "2026-01-01",
                "customers": 1200,
                "transactions": 4500,
                "revenue": 25000.00,
                "currency": "USD",
                "business_segment": "Enterprise",
            },
            {
                "date": "2026-01-02",
                "customers": 850,
                "transactions": 2100,
                "revenue": 9800.50,
                "currency": "USD",
                "business_segment": "SMB",
            },
        ]
    )


# ---------------------------------------------------------------------------
# csv_loader tests
# ---------------------------------------------------------------------------


def test_load_csv_utf8_and_utf8_sig(tmp_path: Path) -> None:
    billing_df = _sample_billing_df()
    utf8_path = tmp_path / "billing_utf8.csv"
    utf8_sig_path = tmp_path / "billing_bom.csv"

    billing_df.to_csv(utf8_path, index=False, encoding="utf-8")
    billing_df.to_csv(utf8_sig_path, index=False, encoding="utf-8-sig")

    loaded_utf8 = load_csv(utf8_path)
    loaded_bom = load_csv(utf8_sig_path)

    assert list(loaded_utf8.columns) == list(billing_df.columns)
    assert list(loaded_bom.columns) == list(billing_df.columns)
    assert "\ufeff" not in loaded_bom.columns[0]
    assert len(loaded_bom) == 3


def test_load_csv_from_binary_and_text_streams() -> None:
    csv_text = _sample_business_metrics_df().to_csv(index=False)
    bom_bytes = ("\ufeff" + csv_text).encode("utf-8")

    df_from_bytes = load_csv(io.BytesIO(bom_bytes))
    df_from_text = load_csv(io.StringIO(csv_text))

    assert len(df_from_bytes) == 2
    assert len(df_from_text) == 2
    assert list(df_from_bytes.columns) == list(_sample_business_metrics_df().columns)


def test_load_ingestion_datasets(tmp_path: Path) -> None:
    billing_path = tmp_path / "cloud_billing.csv"
    metrics_path = tmp_path / "business_metrics.csv"
    _sample_billing_df().to_csv(billing_path, index=False)
    _sample_business_metrics_df().to_csv(metrics_path, index=False)

    billing_df, metrics_df = load_ingestion_datasets(billing_path, metrics_path)
    assert isinstance(billing_df, pd.DataFrame)
    assert isinstance(metrics_df, pd.DataFrame)
    assert len(billing_df) == 3
    assert len(metrics_df) == 2


def test_load_csv_empty_and_whitespace_files(tmp_path: Path) -> None:
    empty_file = tmp_path / "empty.csv"
    empty_file.write_text("", encoding="utf-8")

    whitespace_file = tmp_path / "whitespace.csv"
    whitespace_file.write_text("   \n\n  \n", encoding="utf-8")

    with pytest.raises(CSVEmptyError):
        load_csv(empty_file)

    with pytest.raises(CSVEmptyError):
        load_csv(whitespace_file)


def test_load_csv_malformed_and_missing_files(tmp_path: Path) -> None:
    unclosed_quote = tmp_path / "unclosed.csv"
    unclosed_quote.write_text('date,provider\n"2026-01-01,AWS\n', encoding="utf-8")

    extra_fields = tmp_path / "extra_fields.csv"
    extra_fields.write_text("date,provider\n2026-01-01,AWS,extra\n", encoding="utf-8")

    invalid_utf8 = tmp_path / "binary.csv"
    invalid_utf8.write_bytes(b"\xff\xfe\x00\x00invalid")

    with pytest.raises(CSVMalformedError):
        load_csv(unclosed_quote)

    with pytest.raises(CSVMalformedError):
        load_csv(extra_fields)

    with pytest.raises(CSVMalformedError):
        load_csv(invalid_utf8)

    with pytest.raises(CSVLoadError):
        load_csv(tmp_path / "does_not_exist.csv")


# ---------------------------------------------------------------------------
# provider_mapper tests
# ---------------------------------------------------------------------------


def test_column_normalization() -> None:
    assert normalize_column_name("  Service-Category ") == "service_category"
    assert normalize_column_name("Usage Quantity") == "usage_quantity"
    assert normalize_column_name("\ufeffProject - ID") == "project_id"

    raw_df = pd.DataFrame(
        {
            "Date": ["2026-01-01"],
            "Service-Category": ["Compute"],
            "Usage Quantity": [10],
            "Project - ID": ["p1"],
        }
    )
    normalized = normalize_columns(raw_df)
    assert list(normalized.columns) == [
        "date",
        "service_category",
        "usage_quantity",
        "project_id",
    ]
    # Input DataFrame must not be mutated when inplace=False
    assert "Service-Category" in raw_df.columns


def test_provider_normalization_and_unknown_preservation() -> None:
    assert normalize_provider_name("amazon web services") == "AWS"
    assert normalize_provider_name("  aws  ") == "AWS"
    assert normalize_provider_name("microsoft-azure") == "Azure"
    assert normalize_provider_name("MS Azure") == "Azure"
    assert normalize_provider_name("Google Cloud Platform") == "GCP"
    assert normalize_provider_name("gcp") == "GCP"
    # Unknown providers must be preserved verbatim (trimmed)
    assert normalize_provider_name("  Oracle Cloud  ") == "Oracle Cloud"
    assert normalize_provider_name("DigitalOcean") == "DigitalOcean"

    df = pd.DataFrame(
        {
            "Provider": ["amazon", "Microsoft Azure", "google cloud", "Oracle Cloud", "IBM Cloud"],
            "Cost-USD": [10, 20, 30, 40, 50],
        }
    )
    mapped = normalize_dataframe(df)
    assert list(mapped.columns) == ["provider", "cost_usd"]
    assert mapped["provider"].tolist() == ["AWS", "Azure", "GCP", "Oracle Cloud", "IBM Cloud"]
    assert find_unknown_providers(mapped) == ["Oracle Cloud", "IBM Cloud"]


# ---------------------------------------------------------------------------
# data_validator tests
# ---------------------------------------------------------------------------


def test_valid_billing_csv(tmp_path: Path) -> None:
    csv_path = tmp_path / "cloud_billing.csv"
    df = _sample_billing_df()
    # Use mixed column casing/hyphens and provider aliases to test end-to-end normalization
    df_raw = df.rename(columns={"service_category": "Service-Category", "usage_quantity": "Usage Quantity"})
    df_raw.loc[0, "provider"] = "Amazon Web Services"
    df_raw.loc[1, "provider"] = "microsoft azure"
    df_raw.loc[2, "provider"] = "Google Cloud Platform"
    df_raw.to_csv(csv_path, index=False, encoding="utf-8-sig")

    loaded = load_csv(csv_path)
    result = validate_billing_data(loaded)

    assert result.is_valid is True
    assert result.errors == []
    assert result.warnings == []
    assert result.dataframe["provider"].tolist() == ["AWS", "Azure", "GCP"]
    assert len(result.dataframe) == 3


def test_valid_business_metrics_csv(tmp_path: Path) -> None:
    csv_path = tmp_path / "business_metrics.csv"
    _sample_business_metrics_df().to_csv(csv_path, index=False)

    loaded = load_csv(csv_path)
    result = validate_business_metrics(loaded)

    assert result.is_valid is True
    assert result.errors == []
    assert result.warnings == []
    assert len(result.dataframe) == 2


def test_missing_columns_detected() -> None:
    billing_missing = _sample_billing_df().drop(columns=["cost", "project_id"])
    billing_res = validate_billing_data(billing_missing)
    assert billing_res.is_valid is False
    assert any("cost" in err and "project_id" in err for err in billing_res.errors)

    metrics_missing = _sample_business_metrics_df().drop(columns=["revenue"])
    metrics_res = validate_business_metrics(metrics_missing)
    assert metrics_res.is_valid is False
    assert any("revenue" in err for err in metrics_res.errors)


def test_header_only_empty_dataframe_rejected() -> None:
    empty_billing = _sample_billing_df().iloc[0:0]
    res = validate_billing_data(empty_billing)
    assert res.is_valid is False
    assert any("no data rows" in err.lower() for err in res.errors)


def test_missing_critical_values_and_non_critical_warnings() -> None:
    df = _sample_billing_df()
    df.loc[0, "service"] = None  # critical
    df["cost"] = df["cost"].astype(object)
    df.loc[1, "cost"] = ""  # critical
    df.loc[2, "environment"] = None  # non-critical required

    res = validate_billing_data(df)
    assert res.is_valid is False
    assert any("service" in err for err in res.errors)
    assert any("cost" in err for err in res.errors)
    assert any("environment" in warn for warn in res.warnings)
    # Must never delete invalid rows
    assert len(res.dataframe) == 3


def test_invalid_dates_detected_without_deleting_rows() -> None:
    billing_df = _sample_billing_df()
    billing_df.loc[1, "date"] = "not-a-date"
    billing_df.loc[2, "date"] = "2026-02-30"

    res = validate_billing_data(billing_df)
    assert res.is_valid is False
    assert res.summary["invalid_date_indices"] == [1, 2]
    assert any("date" in err.lower() for err in res.errors)
    assert len(res.dataframe) == 3
    assert res.dataframe.loc[1, "date"] == "not-a-date"

    # Numeric-only date column must not silently turn into 1970 epoch dates
    numeric_date_df = _sample_business_metrics_df()
    numeric_date_df["date"] = [12345, 67890]
    num_res = validate_business_metrics(numeric_date_df)
    assert num_res.is_valid is False
    assert num_res.summary["invalid_date_indices"] == [0, 1]


def test_invalid_numeric_values_detected() -> None:
    billing_df = _sample_billing_df()
    billing_df["cost"] = billing_df["cost"].astype(object)
    billing_df.loc[0, "cost"] = "twenty"
    billing_df.loc[1, "cost"] = float("inf")

    res = validate_billing_data(billing_df)
    assert res.is_valid is False
    assert res.summary["invalid_numeric"]["cost"]["indices"] == [0, 1]
    assert len(res.dataframe) == 3

    metrics_df = _sample_business_metrics_df()
    metrics_df["customers"] = metrics_df["customers"].astype(object)
    metrics_df.loc[0, "customers"] = True  # boolean must be rejected
    metrics_df["revenue"] = metrics_df["revenue"].astype(object)
    metrics_df.loc[1, "revenue"] = "$9,800"

    metrics_res = validate_business_metrics(metrics_df)
    assert metrics_res.is_valid is False
    assert metrics_res.summary["invalid_numeric"]["customers"]["indices"] == [0]
    assert metrics_res.summary["invalid_numeric"]["revenue"]["indices"] == [1]


def test_negative_costs_and_business_metrics_rejected() -> None:
    billing_df = _sample_billing_df()
    billing_df.loc[1, "cost"] = -15.25
    billing_df.loc[2, "usage_quantity"] = -3.0

    billing_res = validate_billing_data(billing_df)
    assert billing_res.is_valid is False
    assert billing_res.summary["negative_error_indices"] == {"cost": [1]}
    assert billing_res.summary["negative_warning_indices"] == {"usage_quantity": [2]}
    assert any("cost" in err and "negative" in err.lower() for err in billing_res.errors)
    assert len(billing_res.dataframe) == 3

    metrics_df = _sample_business_metrics_df()
    metrics_df.loc[0, "customers"] = -10
    metrics_df.loc[1, "transactions"] = -5
    metrics_df.loc[1, "revenue"] = -100.0

    metrics_res = validate_business_metrics(metrics_df)
    assert metrics_res.is_valid is False
    assert metrics_res.summary["negative_error_indices"] == {
        "customers": [0],
        "transactions": [1],
        "revenue": [1],
    }
    assert len(metrics_res.dataframe) == 2


def test_duplicate_records_identified_and_preserved() -> None:
    billing_df = _sample_billing_df()
    # Add an exact duplicate after provider normalization ("amazon" -> "AWS")
    dup_row = billing_df.iloc[[0]].copy()
    dup_row.loc[0, "provider"] = "amazon"
    billing_with_dup = pd.concat([billing_df, dup_row], ignore_index=True)

    res = validate_billing_data(billing_with_dup)
    assert res.is_valid is True
    assert res.summary["duplicate_count"] == 1
    assert res.summary["duplicate_row_indices"] == [3]
    assert any("duplicate" in warn.lower() for warn in res.warnings)
    # Records are never silently deleted
    assert len(res.dataframe) == 4
    assert find_duplicate_records(res.dataframe) == [3]


def test_unknown_provider_preserved_and_reported_in_validation() -> None:
    billing_df = _sample_billing_df()
    billing_df.loc[1, "provider"] = "Oracle Cloud"

    res = validate_billing_data(billing_df)
    assert res.is_valid is True
    assert res.dataframe.loc[1, "provider"] == "Oracle Cloud"
    assert res.summary["unknown_providers"] == ["Oracle Cloud"]
    assert any("Oracle Cloud" in warn for warn in res.warnings)


# ---------------------------------------------------------------------------
# file_handler & end-to-end ingest_csv tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        "   ",
        "../secret.csv",
        "..\\secret.csv",
        "subdir/billing.csv",
        "subdir\\billing.csv",
        "C:billing.csv",
        "billing.exe",
        "CON.csv",
        "nul.csv",
        ".hidden.csv",
        "billing.csv.",
        "bad*name.csv",
        "bad\x00name.csv",
    ],
)
def test_unsafe_filenames_rejected(bad_name: str, tmp_path: Path) -> None:
    with pytest.raises(UnsafeFilenameError):
        validate_safe_filename(bad_name)

    with pytest.raises(UnsafeFilenameError):
        save_validated_csv(_sample_billing_df(), bad_name, target_dir=tmp_path)


def test_save_validated_csv_prevents_silent_overwrite(tmp_path: Path) -> None:
    df = _sample_billing_df()
    validation = validate_billing_data(df)
    assert validation.is_valid is True

    saved_path = save_validated_csv(
        validation.dataframe,
        "cloud_billing.csv",
        target_dir=tmp_path,
        validation_result=validation,
    )
    assert saved_path.exists()

    # Second save without overwrite=True must raise FileAlreadyExistsError
    with pytest.raises(FileAlreadyExistsError):
        save_validated_csv(
            validation.dataframe,
            "cloud_billing.csv",
            target_dir=tmp_path,
            validation_result=validation,
        )

    # Invalid validation result must not be saved
    bad_df = df.copy()
    bad_df.loc[0, "cost"] = -1.0
    bad_validation = validate_billing_data(bad_df)
    with pytest.raises(FileHandlerError):
        save_validated_csv(
            bad_validation.dataframe,
            "invalid_billing.csv",
            target_dir=tmp_path,
            validation_result=bad_validation,
        )

    reloaded = load_raw_csv("cloud_billing.csv", source_dir=tmp_path)
    assert len(reloaded) == 3


def test_ingest_csv_end_to_end(tmp_path: Path) -> None:
    input_csv = tmp_path / "source_billing.csv"
    raw_dir = tmp_path / "data" / "raw"

    df = _sample_billing_df()
    df.loc[0, "provider"] = "aws"
    df.to_csv(input_csv, index=False, encoding="utf-8-sig")

    ingestion = ingest_csv(
        input_csv,
        dataset_type="cloud_billing",
        save_to_raw=True,
        output_filename="validated_billing.csv",
        target_dir=raw_dir,
    )

    assert ingestion.validation.is_valid is True
    assert ingestion.saved_path == raw_dir / "validated_billing.csv"
    assert ingestion.saved_path.exists()
    assert ingestion.dataframe["provider"].tolist() == ["AWS", "Azure", "GCP"]


def test_default_data_raw_relative_save(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    df = _sample_business_metrics_df()
    validation = validate_business_metrics(df)

    saved_path = save_validated_csv(
        validation.dataframe,
        "business_metrics.csv",
        validation_result=validation,
    )
    assert saved_path == Path("data") / "raw" / "business_metrics.csv"
    assert (tmp_path / "data" / "raw" / "business_metrics.csv").is_file()


def test_duplicate_index_and_business_key_warnings() -> None:
    # Non-unique DataFrame index (ignore_index=False) should not break validation
    billing_df = _sample_billing_df()
    billing_df.loc[1, "date"] = "bad-date"
    dup_idx_df = pd.concat([billing_df, billing_df.iloc[[0]]])
    res = validate_billing_data(dup_idx_df)
    assert res.is_valid is False
    assert res.summary["invalid_date_indices"] == [1]
    assert res.summary["duplicate_count"] == 1
    assert len(res.dataframe) == 4

    # Same (date, business_segment, currency) with different revenue warns on key duplicate
    metrics_df = _sample_business_metrics_df()
    extra = metrics_df.iloc[[0]].copy()
    extra["revenue"] = 30000.0
    extra["customers"] = 1200.5  # fractional count warning
    combined = pd.concat([metrics_df, extra], ignore_index=True)
    m_res = validate_business_metrics(combined)
    assert m_res.is_valid is True
    assert m_res.summary["key_duplicate_row_indices"] == [2]
    assert m_res.summary["non_integer_warning_indices"] == {"customers": [2]}


def test_independent_submodule_imports_and_no_streamlit() -> None:
    import sys

    from modules.module_01_data_ingestion.csv_loader import load_csv as sub_load_csv
    from modules.module_01_data_ingestion.data_validator import (
        validate_billing_data as sub_validate_billing,
    )
    from modules.module_01_data_ingestion.file_handler import (
        DEFAULT_RAW_DIR,
        save_validated_csv as sub_save_csv,
    )
    from modules.module_01_data_ingestion.provider_mapper import (
        normalize_dataframe as sub_normalize_df,
    )

    assert callable(sub_load_csv)
    assert callable(sub_validate_billing)
    assert callable(sub_save_csv)
    assert callable(sub_normalize_df)
    assert not DEFAULT_RAW_DIR.is_absolute()
    assert "streamlit" not in sys.modules
