"""Safe file persistence utilities for Module 01 – Data Ingestion."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Iterable

import pandas as pd

from .csv_loader import load_csv
from .data_validator import ValidationResult

DEFAULT_RAW_DIR: Path = Path("data") / "raw"

_UNSAFE_CHARS_PATTERN = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WINDOWS_RESERVED_NAMES: frozenset[str] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


class FileHandlerError(ValueError):
    """Base error raised by Module 01 file handling utilities."""


class UnsafeFilenameError(FileHandlerError):
    """Raised when a filename contains unsafe characters or traversal sequences."""


class FileAlreadyExistsError(FileExistsError):
    """Raised when saving would overwrite an existing file without explicit opt-in."""


def validate_safe_filename(
    filename: str,
    allowed_extensions: Iterable[str] = (".csv",),
) -> str:
    """Validate that a filename is a plain safe filename without path traversal."""
    if not isinstance(filename, str):
        raise UnsafeFilenameError(
            f"Filename must be a string, got {type(filename).__name__}."
        )

    if filename == "" or filename != filename.strip():
        raise UnsafeFilenameError(
            "Filename cannot be empty or have leading/trailing whitespace."
        )

    if filename in {".", ".."} or ".." in filename:
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': parent directory references are not allowed."
        )

    if "/" in filename or "\\" in filename:
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': directory separators are not allowed."
        )

    if _UNSAFE_CHARS_PATTERN.search(filename):
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': contains prohibited characters."
        )

    if filename.startswith(".") or filename.endswith("."):
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': cannot start or end with a dot."
        )

    candidate = Path(filename)
    if candidate.name != filename:
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': must be a single filename without paths."
        )

    stem = candidate.stem
    if not stem:
        raise UnsafeFilenameError(f"Unsafe filename '{filename}': missing file stem.")

    if stem.upper() in _WINDOWS_RESERVED_NAMES:
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': '{stem}' is a reserved OS device name."
        )

    normalized_exts = {ext.lower() for ext in allowed_extensions}
    if candidate.suffix.lower() not in normalized_exts:
        expected = ", ".join(sorted(normalized_exts))
        raise UnsafeFilenameError(
            f"Unsafe filename '{filename}': extension must be one of ({expected})."
        )

    return filename


def resolve_safe_destination(
    filename: str,
    target_dir: str | Path = DEFAULT_RAW_DIR,
    allowed_extensions: Iterable[str] = (".csv",),
) -> Path:
    """Resolve a validated filename inside target_dir and verify no path escape."""
    safe_name = validate_safe_filename(filename, allowed_extensions=allowed_extensions)
    base_dir = Path(target_dir)
    resolved_base = base_dir.resolve()
    resolved_target = (resolved_base / safe_name).resolve()

    if resolved_target.parent != resolved_base or not resolved_target.is_relative_to(
        resolved_base
    ):
        raise UnsafeFilenameError(
            f"Resolved path escapes target directory: {resolved_target}"
        )

    return base_dir / safe_name


def save_validated_csv(
    df: pd.DataFrame,
    filename: str,
    target_dir: str | Path = DEFAULT_RAW_DIR,
    *,
    overwrite: bool = False,
    validation_result: ValidationResult | None = None,
    encoding: str = "utf-8",
) -> Path:
    """Save a validated DataFrame as CSV under data/raw/ without silent overwrites."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected a pandas DataFrame, got {type(df).__name__}.")

    if validation_result is not None and not validation_result.is_valid:
        raise FileHandlerError(
            "Cannot save dataset because validation failed: "
            + "; ".join(validation_result.errors)
        )

    destination = resolve_safe_destination(filename, target_dir=target_dir)
    destination.parent.mkdir(parents=True, exist_ok=True)

    if destination.exists() and not overwrite:
        raise FileAlreadyExistsError(
            f"Refusing to overwrite existing file '{destination}'. "
            "Pass overwrite=True or choose a different filename."
        )

    open_mode = "w" if overwrite else "x"
    try:
        with destination.open(mode=open_mode, encoding=encoding, newline="") as handle:
            df.to_csv(handle, index=False)
    except FileExistsError as exc:
        raise FileAlreadyExistsError(
            f"Refusing to overwrite existing file '{destination}'. "
            "Pass overwrite=True or choose a different filename."
        ) from exc

    return destination


def load_raw_csv(
    filename: str,
    source_dir: str | Path = DEFAULT_RAW_DIR,
) -> pd.DataFrame:
    """Safely load a CSV file from data/raw/ as a Pandas DataFrame."""
    source_path = resolve_safe_destination(filename, target_dir=source_dir)
    return load_csv(source_path)
