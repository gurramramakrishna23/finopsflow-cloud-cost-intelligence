"""Column and cloud provider normalization utilities for Module 01 – Data Ingestion."""

from __future__ import annotations

import re
from typing import Any

import pandas as pd

CANONICAL_PROVIDERS: tuple[str, ...] = ("AWS", "Azure", "GCP")

PROVIDER_ALIASES: dict[str, str] = {
    "aws": "AWS",
    "amazon": "AWS",
    "amazon web services": "AWS",
    "amazon web service": "AWS",
    "amazon cloud": "AWS",
    "aws cloud": "AWS",
    "azure": "Azure",
    "microsoft azure": "Azure",
    "ms azure": "Azure",
    "azure cloud": "Azure",
    "microsoft azure cloud": "Azure",
    "gcp": "GCP",
    "google": "GCP",
    "google cloud": "GCP",
    "google cloud platform": "GCP",
    "gcp cloud": "GCP",
    "gce": "GCP",
}


def _ensure_dataframe(df: pd.DataFrame) -> None:
    """Validate that the input object is a Pandas DataFrame."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}.")


def normalize_column_name(column_name: Any) -> str:
    """Normalize a column name to lowercase with underscores instead of spaces or hyphens."""
    cleaned = str(column_name).lstrip("\ufeff").strip().lower()
    cleaned = re.sub(r"[\s\-]+", "_", cleaned)
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned


def normalize_columns(df: pd.DataFrame, inplace: bool = False) -> pd.DataFrame:
    """Normalize all DataFrame column names to lowercase snake_case."""
    _ensure_dataframe(df)
    target = df if inplace else df.copy()
    target.columns = [normalize_column_name(col) for col in target.columns]
    return target


def normalize_provider_name(provider: Any) -> Any:
    """Normalize AWS, Azure, and GCP aliases while preserving unknown provider names."""
    if provider is None or pd.isna(provider):
        return provider

    if not isinstance(provider, str):
        provider_text = str(provider).strip()
    else:
        provider_text = provider.strip()

    if provider_text == "":
        return ""

    lookup_key = re.sub(r"[\s\-_.]+", " ", provider_text.lower()).strip()
    canonical = PROVIDER_ALIASES.get(lookup_key)
    if canonical is not None:
        return canonical

    return provider_text


def normalize_providers(
    df: pd.DataFrame,
    provider_column: str = "provider",
    inplace: bool = False,
) -> pd.DataFrame:
    """Normalize cloud provider names in the specified DataFrame column."""
    _ensure_dataframe(df)
    target = df if inplace else df.copy()
    if provider_column in target.columns:
        col_data = target[provider_column]
        if isinstance(col_data, pd.DataFrame):
            # Guard against duplicate provider columns before validation catches them.
            return target
        target[provider_column] = col_data.map(normalize_provider_name)
    return target


def find_unknown_providers(
    df: pd.DataFrame,
    provider_column: str = "provider",
) -> list[str]:
    """Return unique non-empty provider names not recognized as AWS, Azure, or GCP."""
    _ensure_dataframe(df)
    if provider_column not in df.columns:
        return []

    col_data = df[provider_column]
    if isinstance(col_data, pd.DataFrame):
        return []

    unknown: list[str] = []
    seen: set[str] = set()
    known_set = set(CANONICAL_PROVIDERS)

    for raw_value in col_data:
        if raw_value is None or pd.isna(raw_value):
            continue
        normalized = normalize_provider_name(raw_value)
        if not isinstance(normalized, str) or normalized == "":
            continue
        if normalized not in known_set and normalized not in seen:
            seen.add(normalized)
            unknown.append(normalized)

    return unknown


def normalize_dataframe(
    df: pd.DataFrame,
    provider_column: str = "provider",
    inplace: bool = False,
) -> pd.DataFrame:
    """Normalize column names and provider names in a single reusable step."""
    normalized = normalize_columns(df, inplace=inplace)
    return normalize_providers(
        normalized,
        provider_column=provider_column,
        inplace=True if inplace else False,
    )
