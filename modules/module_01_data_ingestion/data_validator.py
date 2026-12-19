"""Schema and data quality validation utilities for Module 01 – Data Ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from typing import Any, Literal, Sequence

import numpy as np
import pandas as pd

from .provider_mapper import (
    CANONICAL_PROVIDERS,
    find_unknown_providers,
    normalize_columns,
    normalize_providers,
)

DatasetType = Literal["cloud_billing", "business_metrics"]

BILLING_REQUIRED_COLUMNS: tuple[str, ...] = (
    "date",
    "provider",
    "service",
    "service_category",
    "resource_id",
    "region",
    "usage_quantity",
    "usage_unit",
    "cost",
    "currency",
    "environment",
    "project_id",
)

BILLING_CRITICAL_COLUMNS: tuple[str, ...] = (
    "date",
    "provider",
    "service",
    "usage_quantity",
    "cost",
    "currency",
)

BILLING_NUMERIC_COLUMNS: tuple[str, ...] = ("usage_quantity", "cost")
BILLING_NON_NEGATIVE_ERROR_COLUMNS: tuple[str, ...] = ("cost",)
BILLING_NON_NEGATIVE_WARN_COLUMNS: tuple[str, ...] = ("usage_quantity",)

BUSINESS_METRICS_REQUIRED_COLUMNS: tuple[str, ...] = (
    "date",
    "customers",
    "transactions",
    "revenue",
    "currency",
    "business_segment",
)

BUSINESS_METRICS_CRITICAL_COLUMNS: tuple[str, ...] = (
    "date",
    "customers",
    "transactions",
    "revenue",
    "currency",
    "business_segment",
)

BUSINESS_METRICS_NUMERIC_COLUMNS: tuple[str, ...] = (
    "customers",
    "transactions",
    "revenue",
)
BUSINESS_METRICS_NON_NEGATIVE_ERROR_COLUMNS: tuple[str, ...] = (
    "customers",
    "transactions",
    "revenue",
)
BUSINESS_METRICS_INTEGER_WARN_COLUMNS: tuple[str, ...] = (
    "customers",
    "transactions",
)


@dataclass
class ValidationResult:
    """Structured result returned by dataset validation functions."""

    is_valid: bool
    dataset_type: str
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    dataframe: pd.DataFrame = field(default_factory=pd.DataFrame)
    summary: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of validation results."""
        return {
            "is_valid": self.is_valid,
            "dataset_type": self.dataset_type,
            "errors": list(self.errors),
            "warnings": list(self.warnings),
            "row_count": len(self.dataframe),
            "columns": list(self.dataframe.columns),
            "summary": dict(self.summary),
        }


def _ensure_dataframe(df: pd.DataFrame) -> None:
    """Validate that the input object is a Pandas DataFrame."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}.")


def _is_missing_series(series: pd.Series) -> pd.Series:
    """Return a boolean mask where values are NaN, None, or whitespace-only strings."""
    na_mask = series.isna()
    blank_mask = series.map(
        lambda val: isinstance(val, str) and val.strip() == ""
    )
    return na_mask | blank_mask


def _format_indices(indices: Sequence[Any], limit: int = 10) -> str:
    """Format row indices concisely for validation messages."""
    idx_list = [str(i) for i in indices[:limit]]
    suffix = f" (and {len(indices) - limit} more)" if len(indices) > limit else ""
    return f"[{', '.join(idx_list)}]{suffix}"


def _find_duplicate_column_names(columns: Sequence[Any]) -> list[str]:
    """Return duplicate column names while preserving order of first conflict."""
    seen: set[str] = set()
    duplicates: list[str] = []
    for col in columns:
        name = str(col)
        if name in seen and name not in duplicates:
            duplicates.append(name)
        seen.add(name)
    return duplicates


def validate_required_columns(
    df: pd.DataFrame,
    required_columns: Sequence[str],
) -> list[str]:
    """Return a sorted-order list of required columns missing from the DataFrame."""
    _ensure_dataframe(df)
    present = set(df.columns)
    return [col for col in required_columns if col not in present]


def check_missing_values(
    df: pd.DataFrame,
    columns: Sequence[str],
) -> dict[str, list[Any]]:
    """Return a mapping of column name to row indices with missing values."""
    _ensure_dataframe(df)
    missing_by_column: dict[str, list[Any]] = {}
    for col in columns:
        if col not in df.columns:
            continue
        col_data = df[col]
        if isinstance(col_data, pd.DataFrame):
            continue
        missing_mask = _is_missing_series(col_data)
        if bool(missing_mask.any()):
            missing_by_column[col] = df.index[missing_mask].tolist()
    return missing_by_column


def validate_date_column(
    df: pd.DataFrame,
    date_column: str = "date",
) -> dict[str, Any]:
    """Validate non-missing values in the date column without deleting records."""
    _ensure_dataframe(df)
    if date_column not in df.columns:
        return {"invalid_indices": [], "invalid_samples": []}

    series = df[date_column]
    if isinstance(series, pd.DataFrame):
        return {"invalid_indices": [], "invalid_samples": []}

    missing_mask = _is_missing_series(series)
    non_missing = series[~missing_mask]
    if non_missing.empty:
        return {"invalid_indices": [], "invalid_samples": []}

    if pd.api.types.is_datetime64_any_dtype(non_missing):
        return {"invalid_indices": [], "invalid_samples": []}

    # Reject raw booleans and numeric values so numbers are not coerced from epoch ns.
    non_date_type_mask = non_missing.map(
        lambda v: isinstance(v, (bool, np.bool_, int, float, np.integer, np.floating))
    )
    candidate_strings = non_missing[~non_date_type_mask].map(lambda v: str(v).strip())
    parsed = (
        pd.to_datetime(candidate_strings, errors="coerce", format="mixed")
        if not candidate_strings.empty
        else pd.Series(dtype="datetime64[ns]")
    )

    parsed_iter = iter(parsed.isna().tolist())
    invalid_indices: list[Any] = []
    invalid_samples: list[Any] = []
    for idx, val, is_non_date_type in zip(
        non_missing.index.tolist(),
        non_missing.tolist(),
        non_date_type_mask.tolist(),
    ):
        is_invalid = bool(is_non_date_type) or bool(next(parsed_iter))
        if is_invalid:
            invalid_indices.append(idx)
            if len(invalid_samples) < 5:
                invalid_samples.append(val)

    return {
        "invalid_indices": invalid_indices,
        "invalid_samples": invalid_samples,
    }


def _coerce_numeric_series(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Coerce non-missing values to finite numbers, rejecting booleans and infinities."""
    missing_mask = _is_missing_series(series)
    non_missing_pos = np.flatnonzero(~missing_mask.to_numpy())
    if len(non_missing_pos) == 0:
        empty_num = pd.Series(dtype="float64", index=series.index)
        empty_mask = pd.Series(False, index=series.index)
        return empty_num, empty_mask

    non_missing = series.iloc[non_missing_pos]
    bool_mask = non_missing.map(lambda v: isinstance(v, (bool, np.bool_)))
    cleaned = non_missing.where(~bool_mask, np.nan)
    numeric = pd.to_numeric(cleaned, errors="coerce")

    finite_mask = numeric.map(
        lambda v: bool(pd.notna(v) and np.isfinite(float(v)))
    )
    valid_numeric = pd.to_numeric(numeric.where(finite_mask, np.nan), errors="coerce")

    full_numeric_arr = np.full(len(series), np.nan, dtype="float64")
    full_numeric_arr[non_missing_pos] = valid_numeric.to_numpy(dtype="float64")

    invalid_arr = np.zeros(len(series), dtype=bool)
    invalid_arr[non_missing_pos] = ~finite_mask.to_numpy(dtype=bool)

    return (
        pd.Series(full_numeric_arr, index=series.index, dtype="float64"),
        pd.Series(invalid_arr, index=series.index, dtype=bool),
    )


def validate_numeric_columns(
    df: pd.DataFrame,
    numeric_columns: Sequence[str],
    *,
    non_negative_error_columns: Sequence[str] = (),
    non_negative_warn_columns: Sequence[str] = (),
    integer_warn_columns: Sequence[str] = (),
) -> dict[str, Any]:
    """Validate numeric parseability, non-negativity, and integer warnings."""
    _ensure_dataframe(df)
    invalid_numeric: dict[str, dict[str, Any]] = {}
    negative_errors: dict[str, list[Any]] = {}
    negative_warnings: dict[str, list[Any]] = {}
    non_integer_warnings: dict[str, list[Any]] = {}

    for col in numeric_columns:
        if col not in df.columns:
            continue
        col_data = df[col]
        if isinstance(col_data, pd.DataFrame):
            continue

        numeric_values, invalid_mask = _coerce_numeric_series(col_data)
        invalid_bool = invalid_mask.to_numpy(dtype=bool)
        if bool(invalid_bool.any()):
            bad_indices = df.index[invalid_bool].tolist()
            bad_samples = col_data.iloc[np.flatnonzero(invalid_bool)[:5]].tolist()
            invalid_numeric[col] = {
                "indices": bad_indices,
                "samples": bad_samples,
            }

        valid_num_mask = numeric_values.notna().to_numpy(dtype=bool)
        if col in non_negative_error_columns:
            neg_mask = valid_num_mask & (numeric_values.to_numpy(dtype="float64") < 0)
            if bool(neg_mask.any()):
                negative_errors[col] = df.index[neg_mask].tolist()

        if col in non_negative_warn_columns:
            neg_warn_mask = valid_num_mask & (numeric_values.to_numpy(dtype="float64") < 0)
            if bool(neg_warn_mask.any()):
                negative_warnings[col] = df.index[neg_warn_mask].tolist()

        if col in integer_warn_columns:
            non_int_mask = valid_num_mask & (
                numeric_values.to_numpy(dtype="float64") % 1 != 0
            )
            if bool(non_int_mask.any()):
                non_integer_warnings[col] = df.index[non_int_mask].tolist()

    return {
        "invalid_numeric": invalid_numeric,
        "negative_errors": negative_errors,
        "negative_warnings": negative_warnings,
        "non_integer_warnings": non_integer_warnings,
    }


def _hashable_cell(value: Any) -> Any:
    """Convert unhashable container cells (dict, list, set) into deterministic hashable values."""
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, default=str)
    if isinstance(value, set):
        return tuple(sorted(map(str, value)))
    return value


def find_duplicate_records(
    df: pd.DataFrame,
    subset: Sequence[str] | None = None,
) -> list[Any]:
    """Identify duplicate row indices (all occurrences after the first) without deleting rows."""
    _ensure_dataframe(df)
    if df.empty:
        return []
    if subset is not None and any(col not in df.columns for col in subset):
        return []
    cols = list(subset) if subset is not None else None
    try:
        dup_mask = df.duplicated(subset=cols, keep="first")
    except TypeError:
        target_df = df[cols] if cols is not None else df
        hashable_df = target_df.copy()
        for idx in range(len(hashable_df.columns)):
            col_series = hashable_df.iloc[:, idx]
            if col_series.dtype == object:
                hashable_df.iloc[:, idx] = col_series.map(_hashable_cell)
        dup_mask = hashable_df.duplicated(keep="first")
    return df.index[dup_mask].tolist()


def _validate_dataset(
    df: pd.DataFrame,
    *,
    dataset_type: DatasetType,
    required_columns: Sequence[str],
    critical_columns: Sequence[str],
    numeric_columns: Sequence[str],
    non_negative_error_columns: Sequence[str],
    non_negative_warn_columns: Sequence[str] = (),
    integer_warn_columns: Sequence[str] = (),
    duplicate_key_subset: Sequence[str] | None = None,
    normalize: bool = True,
    fail_on_duplicates: bool = False,
) -> ValidationResult:
    """Shared validation pipeline for FinOpsFlow input datasets."""
    _ensure_dataframe(df)

    if normalize:
        working_df = normalize_columns(df, inplace=False)
        if dataset_type == "cloud_billing":
            working_df = normalize_providers(working_df, inplace=True)
    else:
        working_df = df.copy()

    errors: list[str] = []
    warnings: list[str] = []

    duplicate_cols = _find_duplicate_column_names(working_df.columns)
    if duplicate_cols:
        errors.append(
            f"Duplicate column name(s) detected after normalization: {', '.join(duplicate_cols)}."
        )

    missing_columns = validate_required_columns(working_df, required_columns)
    if missing_columns:
        errors.append(
            f"Missing required column(s) for {dataset_type}: {', '.join(missing_columns)}."
        )

    if len(working_df) == 0:
        errors.append("Dataset contains no data rows.")

    missing_critical = check_missing_values(working_df, critical_columns)
    for col, indices in missing_critical.items():
        errors.append(
            f"Missing critical value(s) in column '{col}' at row index(es) {_format_indices(indices)}."
        )

    non_critical_required = [col for col in required_columns if col not in critical_columns]
    missing_non_critical = check_missing_values(working_df, non_critical_required)
    for col, indices in missing_non_critical.items():
        warnings.append(
            f"Missing value(s) in required column '{col}' at row index(es) {_format_indices(indices)}."
        )

    date_report = validate_date_column(working_df, date_column="date")
    if date_report["invalid_indices"]:
        errors.append(
            f"Invalid date value(s) in column 'date' at row index(es) "
            f"{_format_indices(date_report['invalid_indices'])}; "
            f"samples: {date_report['invalid_samples']}."
        )

    numeric_report = validate_numeric_columns(
        working_df,
        numeric_columns,
        non_negative_error_columns=non_negative_error_columns,
        non_negative_warn_columns=non_negative_warn_columns,
        integer_warn_columns=integer_warn_columns,
    )
    for col, info in numeric_report["invalid_numeric"].items():
        errors.append(
            f"Non-numeric or non-finite value(s) in column '{col}' at row index(es) "
            f"{_format_indices(info['indices'])}; samples: {info['samples']}."
        )
    for col, indices in numeric_report["negative_errors"].items():
        errors.append(
            f"Negative value(s) rejected in column '{col}' at row index(es) "
            f"{_format_indices(indices)}."
        )
    for col, indices in numeric_report["negative_warnings"].items():
        warnings.append(
            f"Negative value(s) detected in column '{col}' at row index(es) "
            f"{_format_indices(indices)}."
        )
    for col, indices in numeric_report["non_integer_warnings"].items():
        warnings.append(
            f"Fractional value(s) in count column '{col}' at row index(es) "
            f"{_format_indices(indices)}."
        )

    unknown_providers: list[str] = []
    if dataset_type == "cloud_billing" and "provider" in working_df.columns:
        unknown_providers = find_unknown_providers(working_df, provider_column="provider")
        if unknown_providers:
            known_list = ", ".join(CANONICAL_PROVIDERS)
            warnings.append(
                f"Unknown provider name(s) preserved: {', '.join(unknown_providers)}. "
                f"Expected one of: {known_list}."
            )

    duplicate_indices = find_duplicate_records(working_df)
    if duplicate_indices:
        dup_message = (
            f"Found {len(duplicate_indices)} duplicate record(s) at row index(es) "
            f"{_format_indices(duplicate_indices)}."
        )
        if fail_on_duplicates:
            errors.append(dup_message)
        else:
            warnings.append(dup_message)

    key_duplicate_indices: list[Any] = []
    if duplicate_key_subset is not None:
        raw_key_dups = find_duplicate_records(working_df, subset=duplicate_key_subset)
        exact_set = set(duplicate_indices)
        key_duplicate_indices = [idx for idx in raw_key_dups if idx not in exact_set]
        if key_duplicate_indices:
            warnings.append(
                f"Found {len(key_duplicate_indices)} record(s) with duplicate key "
                f"{tuple(duplicate_key_subset)} at row index(es) "
                f"{_format_indices(key_duplicate_indices)}."
            )

    summary = {
        "row_count": len(working_df),
        "duplicate_column_names": duplicate_cols,
        "missing_columns": missing_columns,
        "missing_critical_values": missing_critical,
        "missing_non_critical_values": missing_non_critical,
        "invalid_date_indices": date_report["invalid_indices"],
        "invalid_numeric": numeric_report["invalid_numeric"],
        "negative_error_indices": numeric_report["negative_errors"],
        "negative_warning_indices": numeric_report["negative_warnings"],
        "non_integer_warning_indices": numeric_report["non_integer_warnings"],
        "unknown_providers": unknown_providers,
        "duplicate_count": len(duplicate_indices),
        "duplicate_row_indices": duplicate_indices,
        "key_duplicate_row_indices": key_duplicate_indices,
    }

    return ValidationResult(
        is_valid=len(errors) == 0,
        dataset_type=dataset_type,
        errors=errors,
        warnings=warnings,
        dataframe=working_df,
        summary=summary,
    )


def validate_billing_data(
    df: pd.DataFrame,
    *,
    critical_columns: Sequence[str] = BILLING_CRITICAL_COLUMNS,
    normalize: bool = True,
    fail_on_duplicates: bool = False,
) -> ValidationResult:
    """Validate a cloud billing DataFrame against FinOpsFlow Module 01 rules."""
    return _validate_dataset(
        df,
        dataset_type="cloud_billing",
        required_columns=BILLING_REQUIRED_COLUMNS,
        critical_columns=critical_columns,
        numeric_columns=BILLING_NUMERIC_COLUMNS,
        non_negative_error_columns=BILLING_NON_NEGATIVE_ERROR_COLUMNS,
        non_negative_warn_columns=BILLING_NON_NEGATIVE_WARN_COLUMNS,
        normalize=normalize,
        fail_on_duplicates=fail_on_duplicates,
    )


def validate_business_metrics(
    df: pd.DataFrame,
    *,
    critical_columns: Sequence[str] = BUSINESS_METRICS_CRITICAL_COLUMNS,
    normalize: bool = True,
    fail_on_duplicates: bool = False,
) -> ValidationResult:
    """Validate a business metrics DataFrame against FinOpsFlow Module 01 rules."""
    return _validate_dataset(
        df,
        dataset_type="business_metrics",
        required_columns=BUSINESS_METRICS_REQUIRED_COLUMNS,
        critical_columns=critical_columns,
        numeric_columns=BUSINESS_METRICS_NUMERIC_COLUMNS,
        non_negative_error_columns=BUSINESS_METRICS_NON_NEGATIVE_ERROR_COLUMNS,
        integer_warn_columns=BUSINESS_METRICS_INTEGER_WARN_COLUMNS,
        duplicate_key_subset=("date", "business_segment", "currency"),
        normalize=normalize,
        fail_on_duplicates=fail_on_duplicates,
    )


def validate_dataset(
    df: pd.DataFrame,
    dataset_type: DatasetType,
    *,
    normalize: bool = True,
    fail_on_duplicates: bool = False,
) -> ValidationResult:
    """Validate either a 'cloud_billing' or 'business_metrics' DataFrame."""
    if dataset_type == "cloud_billing":
        return validate_billing_data(
            df,
            normalize=normalize,
            fail_on_duplicates=fail_on_duplicates,
        )
    if dataset_type == "business_metrics":
        return validate_business_metrics(
            df,
            normalize=normalize,
            fail_on_duplicates=fail_on_duplicates,
        )
    raise ValueError(
        f"Unsupported dataset_type '{dataset_type}'. "
        "Expected 'cloud_billing' or 'business_metrics'."
    )
