"""Streaming Parquet ingestion pipeline for Module 01 – Data Ingestion."""

from __future__ import annotations

import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Literal, Sequence

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .csv_loader import CSVEmptyError, CSVLoadError
from .data_validator import validate_billing_data
from .provider_mapper import normalize_dataframe

SourceFormat = Literal["aws_cur", "azure_billing", "cloud_billing"]

DEFAULT_PARQUET_DIR: Path = Path("data") / "parquet"

AWS_CUR_REQUIRED_COLUMNS: tuple[str, ...] = (
    "identity/LineItemId",
    "lineItem/UsageAccountId",
    "lineItem/UsageStartDate",
    "lineItem/ProductCode",
    "product/ProductFamily",
    "lineItem/ResourceId",
    "product/region",
    "lineItem/UsageAmount",
    "pricing/unit",
    "lineItem/UnblendedCost",
    "lineItem/CurrencyCode",
)

AZURE_BILLING_REQUIRED_COLUMNS: tuple[str, ...] = (
    "BillingRecordId",
    "SubscriptionId",
    "Date",
    "MeterCategory",
    "MeterSubCategory",
    "ResourceId",
    "ResourceLocation",
    "Quantity",
    "UnitOfMeasure",
    "CostInBillingCurrency",
    "BillingCurrency",
)


@dataclass
class ParquetIngestionReport:
    """Structured report describing a Parquet billing ingestion run."""

    source_format: SourceFormat
    output_dir: Path
    rows_ingested: int
    chunks_processed: int
    files_written: list[Path] = field(default_factory=list)
    billing_months: list[str] = field(default_factory=list)
    total_bytes: int = 0
    compression: str = "zstd"
    duration_seconds: float = 0.0
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-serializable summary of the Parquet ingestion run."""
        return {
            "source_format": self.source_format,
            "output_dir": str(self.output_dir),
            "rows_ingested": self.rows_ingested,
            "chunks_processed": self.chunks_processed,
            "file_count": len(self.files_written),
            "billing_months": list(self.billing_months),
            "total_bytes": self.total_bytes,
            "compression": self.compression,
            "duration_seconds": round(self.duration_seconds, 4),
            "warnings": list(self.warnings),
        }


def _validate_required_source_columns(
    columns: Sequence[str],
    required_columns: Sequence[str],
    source_format: SourceFormat,
) -> None:
    """Ensure raw source data contains all expected schema columns."""
    present = set(columns)
    missing = [col for col in required_columns if col not in present]
    if missing:
        raise ValueError(
            f"Missing required {source_format} column(s): {', '.join(missing)}."
        )


def _prepare_chunk_for_parquet(
    chunk: pd.DataFrame,
    source_format: SourceFormat,
    warnings_out: list[str],
) -> pd.DataFrame:
    """Validate and enrich a billing chunk with partition metadata before Parquet write."""
    if source_format == "aws_cur":
        _validate_required_source_columns(
            chunk.columns, AWS_CUR_REQUIRED_COLUMNS, source_format
        )
        prepared = chunk.copy()
        parsed_dates = pd.to_datetime(
            prepared["lineItem/UsageStartDate"], errors="coerce", utc=True
        )
        if bool(parsed_dates.isna().any()):
            raise ValueError(
                "AWS CUR chunk contains invalid 'lineItem/UsageStartDate' values."
            )
        prepared["usage_date"] = parsed_dates.dt.strftime("%Y-%m-%d")
        prepared["billing_month"] = parsed_dates.dt.strftime("%Y-%m")
        prepared["source_provider"] = "AWS"
        for num_col in ("lineItem/UsageAmount", "lineItem/UnblendedCost", "lineItem/BlendedCost"):
            if num_col in prepared.columns:
                prepared[num_col] = pd.to_numeric(prepared[num_col], errors="raise").astype(
                    "float64"
                )
        return prepared

    if source_format == "azure_billing":
        _validate_required_source_columns(
            chunk.columns, AZURE_BILLING_REQUIRED_COLUMNS, source_format
        )
        prepared = chunk.copy()
        parsed_dates = pd.to_datetime(prepared["Date"], errors="coerce")
        if bool(parsed_dates.isna().any()):
            raise ValueError("Azure billing chunk contains invalid 'Date' values.")
        prepared["usage_date"] = parsed_dates.dt.strftime("%Y-%m-%d")
        prepared["billing_month"] = parsed_dates.dt.strftime("%Y-%m")
        prepared["source_provider"] = "Azure"
        for num_col in ("Quantity", "EffectivePrice", "CostInBillingCurrency"):
            if num_col in prepared.columns:
                prepared[num_col] = pd.to_numeric(prepared[num_col], errors="raise").astype(
                    "float64"
                )
        return prepared

    if source_format == "cloud_billing":
        normalized = normalize_dataframe(chunk)
        validation = validate_billing_data(normalized, normalize=False)
        if not validation.is_valid:
            raise ValueError(
                "Canonical cloud_billing validation failed: "
                + "; ".join(validation.errors)
            )
        warnings_out.extend(validation.warnings)
        prepared = validation.dataframe.copy()
        parsed_dates = pd.to_datetime(prepared["date"], errors="coerce")
        prepared["usage_date"] = parsed_dates.dt.strftime("%Y-%m-%d")
        prepared["billing_month"] = parsed_dates.dt.strftime("%Y-%m")
        return prepared

    raise ValueError(f"Unsupported source_format: {source_format}")


def _write_partitioned_chunk(
    df: pd.DataFrame,
    target_dir: Path,
    *,
    chunk_index: int,
    compression: str,
    row_group_size: int,
) -> tuple[list[Path], set[str], int]:
    """Write a prepared DataFrame chunk into Hive-partitioned Parquet files."""
    written_files: list[Path] = []
    months: set[str] = set()
    total_bytes = 0

    for month_value, month_df in df.groupby("billing_month", sort=True):
        month_str = str(month_value)
        months.add(month_str)
        part_dir = target_dir / f"billing_month={month_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        part_file = part_dir / f"part-{chunk_index:05d}.parquet"

        # Drop redundant partition column inside file so Hive partition discovery stays clean.
        payload_df = month_df.drop(columns=["billing_month"]).reset_index(drop=True)
        table = pa.Table.from_pandas(payload_df, preserve_index=False)
        pq.write_table(
            table,
            part_file,
            compression=compression,
            row_group_size=row_group_size,
            use_dictionary=True,
        )
        written_files.append(part_file)
        total_bytes += part_file.stat().st_size

    return written_files, months, total_bytes


def ingest_chunks_to_parquet(
    chunks: Iterator[pd.DataFrame],
    source_format: SourceFormat,
    output_dir: str | Path,
    *,
    compression: str = "zstd",
    row_group_size: int = 100_000,
    overwrite: bool = True,
) -> ParquetIngestionReport:
    """Ingest a stream of billing DataFrame chunks into Hive-partitioned Parquet files."""
    start_time = time.perf_counter()
    target_dir = Path(output_dir)

    if target_dir.exists():
        if not overwrite and any(target_dir.iterdir()):
            raise FileExistsError(
                f"Parquet output directory '{target_dir}' already exists and overwrite=False."
            )
        if overwrite:
            shutil.rmtree(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    total_rows = 0
    chunks_processed = 0
    files_written: list[Path] = []
    months_seen: set[str] = set()
    total_bytes = 0
    warnings_out: list[str] = []

    for chunk_idx, raw_chunk in enumerate(chunks):
        if raw_chunk.empty:
            continue
        prepared = _prepare_chunk_for_parquet(raw_chunk, source_format, warnings_out)
        written, months, nbytes = _write_partitioned_chunk(
            prepared,
            target_dir,
            chunk_index=chunk_idx,
            compression=compression,
            row_group_size=row_group_size,
        )
        total_rows += len(prepared)
        chunks_processed += 1
        files_written.extend(written)
        months_seen.update(months)
        total_bytes += nbytes

    if total_rows == 0:
        raise CSVEmptyError(f"No rows ingested for source_format '{source_format}'.")

    duration = time.perf_counter() - start_time
    return ParquetIngestionReport(
        source_format=source_format,
        output_dir=target_dir,
        rows_ingested=total_rows,
        chunks_processed=chunks_processed,
        files_written=files_written,
        billing_months=sorted(months_seen),
        total_bytes=total_bytes,
        compression=compression,
        duration_seconds=duration,
        warnings=list(dict.fromkeys(warnings_out)),
    )


def ingest_csv_to_parquet(
    csv_path: str | Path,
    source_format: SourceFormat,
    output_dir: str | Path,
    *,
    chunk_size: int = 100_000,
    compression: str = "zstd",
    row_group_size: int = 100_000,
    overwrite: bool = True,
    encoding: str = "utf-8-sig",
) -> ParquetIngestionReport:
    """Read a billing CSV file in chunks and write compressed Hive-partitioned Parquet."""
    source = Path(csv_path)
    if not source.exists():
        raise CSVLoadError(f"Billing CSV file not found: {source}")
    if not source.is_file():
        raise CSVLoadError(f"Billing CSV path is not a file: {source}")
    if source.stat().st_size == 0:
        raise CSVEmptyError(f"Billing CSV file is empty: {source}")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be > 0.")

    def _csv_chunk_iter() -> Iterator[pd.DataFrame]:
        try:
            with pd.read_csv(
                source,
                chunksize=chunk_size,
                encoding=encoding,
                low_memory=False,
            ) as reader:
                for chunk in reader:
                    yield chunk
        except pd.errors.EmptyDataError as exc:
            raise CSVEmptyError(f"Billing CSV file contains no data: {source}") from exc

    return ingest_chunks_to_parquet(
        _csv_chunk_iter(),
        source_format=source_format,
        output_dir=output_dir,
        compression=compression,
        row_group_size=row_group_size,
        overwrite=overwrite,
    )
