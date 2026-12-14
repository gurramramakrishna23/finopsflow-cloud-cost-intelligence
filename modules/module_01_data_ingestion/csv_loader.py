"""CSV loading utilities for Module 01 – Data Ingestion."""

from __future__ import annotations

import csv
import io
import warnings
from pathlib import Path
from typing import IO, Any, Sequence, Union

import pandas as pd

SUPPORTED_ENCODINGS: tuple[str, ...] = ("utf-8-sig", "utf-8")

CSVSource = Union[str, Path, IO[bytes], IO[str]]


class CSVLoadError(ValueError):
    """Base exception raised when a CSV file cannot be loaded."""


class CSVEmptyError(CSVLoadError):
    """Raised when a CSV file is empty or contains no readable data."""


class CSVMalformedError(CSVLoadError):
    """Raised when a CSV file is malformed, unreadable, or fails decoding."""


def _is_empty_text(text: str) -> bool:
    """Return True if CSV text contains no non-whitespace characters."""
    return len(text.strip()) == 0


def _read_bytes_from_source(source: CSVSource) -> bytes | str:
    """Read raw bytes or string content from a path or file-like stream."""
    if isinstance(source, (str, Path)):
        path = Path(source)
        if not path.exists():
            raise CSVLoadError(f"CSV file not found: {path}")
        if not path.is_file():
            raise CSVLoadError(f"CSV source is not a file: {path}")
        if path.stat().st_size == 0:
            raise CSVEmptyError(f"CSV file is empty: {path}")
        try:
            return path.read_bytes()
        except OSError as exc:
            raise CSVLoadError(f"Unable to read CSV file '{path}': {exc}") from exc

    if hasattr(source, "read"):
        if getattr(source, "seekable", lambda: False)():
            source.seek(0)
        raw = source.read()
        if isinstance(raw, (bytes, bytearray)):
            data = bytes(raw)
            if len(data) == 0:
                raise CSVEmptyError("CSV stream is empty.")
            return data
        if isinstance(raw, str):
            if _is_empty_text(raw):
                raise CSVEmptyError("CSV stream is empty.")
            return raw
        raise CSVLoadError(
            f"Unsupported stream read result type: {type(raw).__name__}"
        )

    raise TypeError(
        "CSV source must be a file path (str or Path) or a readable file-like object."
    )


def _decode_bytes(raw_bytes: bytes, encodings: Sequence[str]) -> str:
    """Decode raw bytes using the first compatible encoding."""
    if b"\x00" in raw_bytes:
        raise CSVMalformedError("CSV file contains null bytes and cannot be parsed.")

    last_error: UnicodeDecodeError | None = None
    for encoding in encodings:
        try:
            return raw_bytes.decode(encoding)
        except UnicodeDecodeError as exc:
            last_error = exc

    tried = ", ".join(encodings)
    raise CSVMalformedError(
        f"Unable to decode CSV content using encodings ({tried}): {last_error}"
    ) from last_error


def _parse_csv_text(
    text: str,
    *,
    dtype: Any = None,
    na_values: Any = None,
    keep_default_na: bool = True,
) -> pd.DataFrame:
    """Parse decoded CSV text into a DataFrame while catching malformed content."""
    if "\x00" in text:
        raise CSVMalformedError("CSV text contains null bytes and cannot be parsed.")
    if _is_empty_text(text):
        raise CSVEmptyError("CSV file is empty or contains only whitespace.")

    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always", pd.errors.ParserWarning)
        try:
            df = pd.read_csv(
                io.StringIO(text),
                dtype=dtype,
                na_values=na_values,
                keep_default_na=keep_default_na,
                index_col=False,
                on_bad_lines="error",
            )
        except pd.errors.EmptyDataError as exc:
            raise CSVEmptyError("CSV file contains no columns or data.") from exc
        except (pd.errors.ParserError, csv.Error, ValueError) as exc:
            raise CSVMalformedError(f"Malformed CSV content: {exc}") from exc

    for warning in caught_warnings:
        if issubclass(warning.category, pd.errors.ParserWarning):
            raise CSVMalformedError(f"Malformed CSV structure: {warning.message}")

    return df


def load_csv(
    source: CSVSource,
    encodings: Sequence[str] = SUPPORTED_ENCODINGS,
    *,
    dtype: Any = None,
    na_values: Any = None,
    keep_default_na: bool = True,
) -> pd.DataFrame:
    """Load a CSV file or stream into a Pandas DataFrame.

    Supports UTF-8 and UTF-8-SIG encodings by default and raises descriptive
    ``CSVLoadError`` subclasses for empty, missing, undecodable, or malformed
    CSV inputs.
    """
    if source is None:
        raise TypeError("CSV source cannot be None.")
    if not encodings:
        raise ValueError("At least one encoding must be provided.")

    raw_content = _read_bytes_from_source(source)
    if isinstance(raw_content, bytes):
        text = _decode_bytes(raw_content, encodings)
    else:
        text = raw_content.lstrip("\ufeff")

    return _parse_csv_text(
        text,
        dtype=dtype,
        na_values=na_values,
        keep_default_na=keep_default_na,
    )


def load_ingestion_datasets(
    billing_source: CSVSource,
    metrics_source: CSVSource,
    encodings: Sequence[str] = SUPPORTED_ENCODINGS,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load both cloud billing and business metrics CSV sources into DataFrames."""
    billing_df = load_csv(billing_source, encodings=encodings)
    metrics_df = load_csv(metrics_source, encodings=encodings)
    return billing_df, metrics_df
