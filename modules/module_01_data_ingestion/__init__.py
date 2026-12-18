"""Module 01 – Data Ingestion for FinOpsFlow."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from .audit_exporter import (
    DEFAULT_AUDIT_DIR,
    AuditDatasetType,
    DataQualityAuditReport,
    audit_and_export_csv,
    build_data_quality_audit,
    export_data_quality_audit,
)
from .csv_loader import (
    SUPPORTED_ENCODINGS,
    CSVEmptyError,
    CSVLoadError,
    CSVMalformedError,
    CSVSource,
    load_csv,
    load_ingestion_datasets,
)
from .data_validator import (
    BILLING_CRITICAL_COLUMNS,
    BILLING_NUMERIC_COLUMNS,
    BILLING_REQUIRED_COLUMNS,
    BUSINESS_METRICS_CRITICAL_COLUMNS,
    BUSINESS_METRICS_NUMERIC_COLUMNS,
    BUSINESS_METRICS_REQUIRED_COLUMNS,
    DatasetType,
    ValidationResult,
    check_missing_values,
    find_duplicate_records,
    validate_billing_data,
    validate_business_metrics,
    validate_dataset,
    validate_date_column,
    validate_numeric_columns,
    validate_required_columns,
)
from .file_handler import (
    DEFAULT_RAW_DIR,
    FileAlreadyExistsError,
    FileHandlerError,
    UnsafeFilenameError,
    load_raw_csv,
    resolve_safe_destination,
    save_validated_csv,
    validate_safe_filename,
)
from .mock_billing_generator import (
    DEFAULT_RAW_DATASETS_DIR,
    GeneratedDatasetsResult,
    generate_mock_billing_datasets,
    iter_mock_aws_cur_chunks,
    iter_mock_azure_billing_chunks,
)
from .parquet_ingestor import (
    AWS_CUR_REQUIRED_COLUMNS,
    AZURE_BILLING_REQUIRED_COLUMNS,
    DEFAULT_PARQUET_DIR,
    ParquetIngestionReport,
    SourceFormat,
    ingest_chunks_to_parquet,
    ingest_csv_to_parquet,
)
from .provider_mapper import (
    CANONICAL_PROVIDERS,
    PROVIDER_ALIASES,
    find_unknown_providers,
    normalize_column_name,
    normalize_columns,
    normalize_dataframe,
    normalize_provider_name,
    normalize_providers,
)


@dataclass
class IngestionResult:
    """Combined output of loading, normalizing, validating, and optionally saving a CSV."""

    dataframe: pd.DataFrame
    validation: ValidationResult
    saved_path: Path | None = None


def ingest_csv(
    source: CSVSource,
    dataset_type: DatasetType,
    *,
    save_to_raw: bool = False,
    output_filename: str | None = None,
    target_dir: str | Path = DEFAULT_RAW_DIR,
    overwrite: bool = False,
    fail_on_duplicates: bool = False,
    encodings: tuple[str, ...] = SUPPORTED_ENCODINGS,
) -> IngestionResult:
    """Load, normalize, validate, and optionally persist a FinOpsFlow CSV dataset."""
    raw_df = load_csv(source, encodings=encodings)
    normalized_df = normalize_dataframe(raw_df)
    validation = validate_dataset(
        normalized_df,
        dataset_type=dataset_type,
        normalize=False,
        fail_on_duplicates=fail_on_duplicates,
    )

    saved_path: Path | None = None
    if save_to_raw and validation.is_valid:
        default_name = f"{dataset_type}.csv"
        filename = output_filename or default_name
        saved_path = save_validated_csv(
            validation.dataframe,
            filename,
            target_dir=target_dir,
            overwrite=overwrite,
            validation_result=validation,
        )

    return IngestionResult(
        dataframe=validation.dataframe,
        validation=validation,
        saved_path=saved_path,
    )


__all__ = [
    # CSV Loader
    "SUPPORTED_ENCODINGS",
    "CSVSource",
    "CSVLoadError",
    "CSVEmptyError",
    "CSVMalformedError",
    "load_csv",
    "load_ingestion_datasets",
    # Provider & Column Mapper
    "CANONICAL_PROVIDERS",
    "PROVIDER_ALIASES",
    "normalize_column_name",
    "normalize_columns",
    "normalize_provider_name",
    "normalize_providers",
    "find_unknown_providers",
    "normalize_dataframe",
    # Data Validator
    "DatasetType",
    "BILLING_REQUIRED_COLUMNS",
    "BILLING_CRITICAL_COLUMNS",
    "BILLING_NUMERIC_COLUMNS",
    "BUSINESS_METRICS_REQUIRED_COLUMNS",
    "BUSINESS_METRICS_CRITICAL_COLUMNS",
    "BUSINESS_METRICS_NUMERIC_COLUMNS",
    "ValidationResult",
    "validate_required_columns",
    "check_missing_values",
    "validate_date_column",
    "validate_numeric_columns",
    "find_duplicate_records",
    "validate_billing_data",
    "validate_business_metrics",
    "validate_dataset",
    # File Handler
    "DEFAULT_RAW_DIR",
    "FileHandlerError",
    "UnsafeFilenameError",
    "FileAlreadyExistsError",
    "validate_safe_filename",
    "resolve_safe_destination",
    "save_validated_csv",
    "load_raw_csv",
    # High-level Ingestion Helper
    "IngestionResult",
    "ingest_csv",
    # Week 1 Mock Generators & Parquet Ingestion
    "DEFAULT_RAW_DATASETS_DIR",
    "GeneratedDatasetsResult",
    "iter_mock_aws_cur_chunks",
    "iter_mock_azure_billing_chunks",
    "generate_mock_billing_datasets",
    "SourceFormat",
    "DEFAULT_PARQUET_DIR",
    "AWS_CUR_REQUIRED_COLUMNS",
    "AZURE_BILLING_REQUIRED_COLUMNS",
    "ParquetIngestionReport",
    "ingest_chunks_to_parquet",
    "ingest_csv_to_parquet",
    # Data-Quality Audit Exporter
    "DEFAULT_AUDIT_DIR",
    "AuditDatasetType",
    "DataQualityAuditReport",
    "build_data_quality_audit",
    "export_data_quality_audit",
    "audit_and_export_csv",
]
