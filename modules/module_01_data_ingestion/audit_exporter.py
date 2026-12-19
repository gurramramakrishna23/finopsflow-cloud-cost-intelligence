"""Data-quality audit summary and export utilities for Module 01 – Data Ingestion."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Sequence

import pandas as pd

from .csv_loader import SUPPORTED_ENCODINGS, CSVSource, load_csv
from .data_validator import (
    _is_missing_series,
    find_duplicate_records,
    validate_dataset,
)
from .file_handler import (
    FileAlreadyExistsError,
    resolve_safe_destination,
)
from .parquet_ingestor import (
    AWS_CUR_REQUIRED_COLUMNS,
    AZURE_BILLING_REQUIRED_COLUMNS,
)
from .provider_mapper import normalize_dataframe

AuditDatasetType = Literal["cloud_billing", "business_metrics", "aws_cur", "azure_billing"]

DEFAULT_AUDIT_DIR: Path = Path("data") / "audits"


@dataclass(frozen=True)
class DataQualityAuditReport:
    """Structured data-quality audit summary with nulls, duplicates, and provider totals."""

    dataset_type: str
    row_count: int
    column_count: int
    is_valid: bool
    null_counts: dict[str, int] = field(default_factory=dict)
    total_missing_cells: int = 0
    duplicate_count: int = 0
    duplicate_key_count: int = 0
    provider_totals: list[dict[str, Any]] = field(default_factory=list)
    validation_errors: list[str] = field(default_factory=list)
    validation_warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable audit summary dictionary."""
        return {
            "dataset_type": self.dataset_type,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "is_valid": self.is_valid,
            "total_missing_cells": self.total_missing_cells,
            "null_counts": dict(self.null_counts),
            "duplicate_count": self.duplicate_count,
            "duplicate_key_count": self.duplicate_key_count,
            "provider_totals": [dict(entry) for entry in self.provider_totals],
            "validation_errors": list(self.validation_errors),
            "validation_warnings": list(self.validation_warnings),
        }

    def to_markdown(self) -> str:
        """Render a concise Markdown summary suitable for ingestion audit logs."""
        lines = [
            f"# Data-Quality Audit Report (`{self.dataset_type}`)",
            "",
            f"- **Validation Status:** {'Valid' if self.is_valid else 'Invalid'}",
            f"- **Rows:** {self.row_count}",
            f"- **Columns:** {self.column_count}",
            f"- **Total Missing / Blank Cells:** {self.total_missing_cells}",
            f"- **Exact Duplicate Rows:** {self.duplicate_count}",
            f"- **Duplicate Business Keys:** {self.duplicate_key_count}",
            "",
            "## Null / Missing Counts by Column",
            "",
            "| Column | Missing Count |",
            "|---|---:|",
        ]
        for col, count in self.null_counts.items():
            lines.append(f"| `{col}` | {count} |")

        if self.provider_totals:
            lines.extend(
                [
                    "",
                    "## Provider Totals",
                    "",
                    "| Provider | Rows | Total Cost | Total Usage | Currencies |",
                    "|---|---:|---:|---:|---|",
                ]
            )
            for item in self.provider_totals:
                currencies = ", ".join(item.get("currencies", [])) or "N/A"
                lines.append(
                    f"| {item['provider']} | {item['row_count']} | "
                    f"{item['total_cost']:.4f} | {item['total_usage_quantity']:.4f} | {currencies} |"
                )

        if self.validation_errors:
            lines.extend(["", "## Validation Errors", ""])
            lines.extend(f"- {err}" for err in self.validation_errors)

        if self.validation_warnings:
            lines.extend(["", "## Validation Warnings", ""])
            lines.extend(f"- {warn}" for warn in self.validation_warnings)

        return "\n".join(lines) + "\n"


def _compute_null_counts(df: pd.DataFrame) -> dict[str, int]:
    """Count NaN, None, and whitespace-only cells per column safely."""
    counts: dict[str, int] = {}
    for idx, col_name in enumerate(df.columns):
        series = df.iloc[:, idx]
        missing = int(_is_missing_series(series).sum())
        key = str(col_name)
        counts[key] = counts.get(key, 0) + missing
    return counts


def _to_clean_numeric(series: pd.Series) -> pd.Series:
    """Coerce numeric values safely while treating unparseable cells as 0.0."""
    cleaned = pd.to_numeric(series, errors="coerce").fillna(0.0)
    return cleaned.where(cleaned.map(pd.notna), 0.0).astype("float64")


def _summarize_provider_totals(
    df: pd.DataFrame,
    *,
    provider_series: pd.Series,
    cost_col: str | None,
    usage_col: str | None,
    currency_col: str | None,
) -> list[dict[str, Any]]:
    """Aggregate row counts, cost totals, usage totals, and currencies by provider."""
    if df.empty:
        return []

    working = pd.DataFrame(
        {
            "_provider": provider_series.fillna("Unknown").astype(str).str.strip().replace("", "Unknown"),
            "_cost": _to_clean_numeric(df[cost_col]) if cost_col and cost_col in df.columns else 0.0,
            "_usage": _to_clean_numeric(df[usage_col]) if usage_col and usage_col in df.columns else 0.0,
            "_currency": (
                df[currency_col].fillna("UNKNOWN").astype(str).str.strip().str.upper().replace("", "UNKNOWN")
                if currency_col and currency_col in df.columns
                else "UNKNOWN"
            ),
        }
    )

    totals: list[dict[str, Any]] = []
    for provider_name, group in working.groupby("_provider", sort=True):
        currencies = sorted(c for c in group["_currency"].unique().tolist() if c and c != "UNKNOWN")
        totals.append(
            {
                "provider": str(provider_name),
                "row_count": int(len(group)),
                "total_cost": round(float(group["_cost"].sum()), 4),
                "total_usage_quantity": round(float(group["_usage"].sum()), 4),
                "currencies": currencies,
            }
        )
    return totals


def _audit_raw_cloud_export(
    df: pd.DataFrame,
    *,
    dataset_type: Literal["aws_cur", "azure_billing"],
    required_columns: Sequence[str],
    provider_label: str,
    cost_col: str,
    usage_col: str,
    currency_col: str,
) -> DataQualityAuditReport:
    """Build a non-destructive audit report for raw AWS CUR or Azure billing exports."""
    present = set(df.columns)
    missing_cols = [col for col in required_columns if col not in present]
    errors: list[str] = []
    warnings: list[str] = []

    if missing_cols:
        errors.append(
            f"Missing required {dataset_type} column(s): {', '.join(missing_cols)}."
        )
    if df.empty:
        errors.append("Dataset contains no data rows.")

    null_counts = _compute_null_counts(df)
    total_missing = sum(null_counts.values())
    duplicate_indices = find_duplicate_records(df)
    if duplicate_indices:
        warnings.append(f"Found {len(duplicate_indices)} duplicate record(s).")

    provider_series = pd.Series([provider_label] * len(df), index=df.index, dtype=object)
    provider_totals = _summarize_provider_totals(
        df,
        provider_series=provider_series,
        cost_col=cost_col,
        usage_col=usage_col,
        currency_col=currency_col,
    )

    return DataQualityAuditReport(
        dataset_type=dataset_type,
        row_count=len(df),
        column_count=len(df.columns),
        is_valid=len(errors) == 0,
        null_counts=null_counts,
        total_missing_cells=total_missing,
        duplicate_count=len(duplicate_indices),
        duplicate_key_count=0,
        provider_totals=provider_totals,
        validation_errors=errors,
        validation_warnings=warnings,
    )


def build_data_quality_audit(
    df: pd.DataFrame,
    *,
    dataset_type: AuditDatasetType = "cloud_billing",
    normalize: bool = True,
) -> DataQualityAuditReport:
    """Audit a DataFrame for missing cells, duplicates, validation status, and provider totals."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}.")

    if dataset_type == "aws_cur":
        return _audit_raw_cloud_export(
            df,
            dataset_type="aws_cur",
            required_columns=AWS_CUR_REQUIRED_COLUMNS,
            provider_label="AWS",
            cost_col="lineItem/UnblendedCost",
            usage_col="lineItem/UsageAmount",
            currency_col="lineItem/CurrencyCode",
        )

    if dataset_type == "azure_billing":
        return _audit_raw_cloud_export(
            df,
            dataset_type="azure_billing",
            required_columns=AZURE_BILLING_REQUIRED_COLUMNS,
            provider_label="Azure",
            cost_col="CostInBillingCurrency",
            usage_col="Quantity",
            currency_col="BillingCurrency",
        )

    if dataset_type not in {"cloud_billing", "business_metrics"}:
        raise ValueError(
            f"Unsupported dataset_type '{dataset_type}'. "
            "Expected 'cloud_billing', 'business_metrics', 'aws_cur', or 'azure_billing'."
        )

    working = normalize_dataframe(df) if normalize else df.copy()
    validation = validate_dataset(working, dataset_type=dataset_type, normalize=False)
    audited_df = validation.dataframe
    null_counts = _compute_null_counts(audited_df)
    total_missing = sum(null_counts.values())

    provider_totals: list[dict[str, Any]] = []
    if dataset_type == "cloud_billing" and "provider" in audited_df.columns:
        provider_totals = _summarize_provider_totals(
            audited_df,
            provider_series=audited_df["provider"],
            cost_col="cost",
            usage_col="usage_quantity",
            currency_col="currency",
        )

    return DataQualityAuditReport(
        dataset_type=dataset_type,
        row_count=len(audited_df),
        column_count=len(audited_df.columns),
        is_valid=validation.is_valid,
        null_counts=null_counts,
        total_missing_cells=total_missing,
        duplicate_count=int(validation.summary.get("duplicate_count", 0)),
        duplicate_key_count=len(validation.summary.get("key_duplicate_row_indices", [])),
        provider_totals=provider_totals,
        validation_errors=list(validation.errors),
        validation_warnings=list(validation.warnings),
    )


def export_data_quality_audit(
    report: DataQualityAuditReport,
    output_filename: str,
    *,
    output_dir: str | Path = DEFAULT_AUDIT_DIR,
    overwrite: bool = True,
    encoding: str = "utf-8",
) -> Path:
    """Persist a DataQualityAuditReport as safe JSON or Markdown under output_dir."""
    destination = resolve_safe_destination(
        output_filename,
        target_dir=output_dir,
        allowed_extensions=(".json", ".md"),
    )
    destination.parent.mkdir(parents=True, exist_ok=True)

    if destination.exists() and not overwrite:
        raise FileAlreadyExistsError(
            f"Refusing to overwrite existing audit file '{destination}'. "
            "Pass overwrite=True or choose a different filename."
        )

    content = (
        report.to_markdown()
        if destination.suffix.lower() == ".md"
        else json.dumps(report.to_dict(), indent=2) + "\n"
    )
    destination.write_text(content, encoding=encoding)
    return destination


def audit_and_export_csv(
    source: CSVSource,
    output_filename: str,
    *,
    dataset_type: AuditDatasetType = "cloud_billing",
    output_dir: str | Path = DEFAULT_AUDIT_DIR,
    overwrite: bool = True,
    normalize: bool = True,
    encodings: Sequence[str] = SUPPORTED_ENCODINGS,
) -> tuple[DataQualityAuditReport, Path]:
    """Load a CSV source, run a data-quality audit, and write the summary report."""
    df = load_csv(source, encodings=encodings)
    report = build_data_quality_audit(df, dataset_type=dataset_type, normalize=normalize)
    saved_path = export_data_quality_audit(
        report,
        output_filename,
        output_dir=output_dir,
        overwrite=overwrite,
    )
    return report, saved_path
