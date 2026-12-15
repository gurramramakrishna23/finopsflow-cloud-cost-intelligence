"""DuckDB EXPLAIN ANALYZE profiling and partition/row-group pruning verification."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

import duckdb

_BILLING_MONTH_PATTERN = re.compile(r"^\d{4}-\d{2}$")
_SCANNING_FILES_PATTERN = re.compile(r"^\s*(\d+)\s*/\s*(\d+)\s*$")

_ALLOWED_PRUNING_TARGETS: dict[str, tuple[str, str]] = {
    "aws_cur_parquet_vw": ("COUNT(*)", "billing_month"),
    "azure_billing_parquet_vw": ("COUNT(*)", "billing_month"),
    "unified_billing_staging": ("SUM(effective_cost)", "billing_month"),
}


@dataclass(frozen=True)
class TableScanStats:
    """Extracted execution metrics for a single DuckDB TABLE_SCAN operator."""

    operator_name: str
    table_name: str | None
    rows_scanned: int
    rows_emitted: int
    files_scanned: int | None = None
    total_files: int | None = None
    file_filters: str | None = None
    pushdown_filters: str | None = None
    filenames: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of this scan operator."""
        return {
            "operator_name": self.operator_name,
            "table_name": self.table_name,
            "rows_scanned": self.rows_scanned,
            "rows_emitted": self.rows_emitted,
            "files_scanned": self.files_scanned,
            "total_files": self.total_files,
            "file_filters": self.file_filters,
            "pushdown_filters": self.pushdown_filters,
            "file_count": len(self.filenames),
        }


@dataclass(frozen=True)
class ExplainAnalyzeReport:
    """Parsed summary from DuckDB EXPLAIN (ANALYZE, FORMAT JSON)."""

    sql: str
    latency_ms: float
    cumulative_rows_scanned: int
    result_cardinality: int
    table_scans: list[TableScanStats] = field(default_factory=list)
    plan_text: str = ""
    raw_plan: dict[str, Any] = field(default_factory=dict)

    @property
    def total_files_scanned(self) -> int | None:
        """Return total Parquet files read across scan nodes, or None if not Parquet."""
        file_counts = [s.files_scanned for s in self.table_scans if s.files_scanned is not None]
        return sum(file_counts) if file_counts else None

    @property
    def total_files_available(self) -> int | None:
        """Return total candidate Parquet files across scan nodes, or None if not Parquet."""
        totals = [s.total_files for s in self.table_scans if s.total_files is not None]
        return sum(totals) if totals else None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of the EXPLAIN ANALYZE report."""
        return {
            "sql": self.sql,
            "latency_ms": round(self.latency_ms, 3),
            "cumulative_rows_scanned": self.cumulative_rows_scanned,
            "result_cardinality": self.result_cardinality,
            "total_files_scanned": self.total_files_scanned,
            "total_files_available": self.total_files_available,
            "table_scans": [scan.to_dict() for scan in self.table_scans],
        }


@dataclass(frozen=True)
class PruningVerificationResult:
    """Comparison of unfiltered vs. predicate-filtered query scan metrics."""

    target_name: str
    predicate: str
    unfiltered_rows_scanned: int
    filtered_rows_scanned: int
    filtered_rows_returned: int
    files_scanned: int | None
    total_files: int | None
    partition_or_row_group_pruned: bool
    scan_reduction_ratio: float
    file_reduction_ratio: float | None
    latency_ms: float

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of pruning verification."""
        return {
            "target_name": self.target_name,
            "predicate": self.predicate,
            "unfiltered_rows_scanned": self.unfiltered_rows_scanned,
            "filtered_rows_scanned": self.filtered_rows_scanned,
            "filtered_rows_returned": self.filtered_rows_returned,
            "files_scanned": self.files_scanned,
            "total_files": self.total_files,
            "partition_or_row_group_pruned": self.partition_or_row_group_pruned,
            "scan_reduction_ratio": round(self.scan_reduction_ratio, 4),
            "file_reduction_ratio": (
                round(self.file_reduction_ratio, 4)
                if self.file_reduction_ratio is not None
                else None
            ),
            "latency_ms": round(self.latency_ms, 3),
        }


def _strip_trailing_semicolon(sql: str) -> str:
    """Normalize SQL statement text for EXPLAIN wrapping."""
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        raise ValueError("SQL query cannot be empty.")
    return cleaned


def _parse_scanning_files(extra_info: dict[str, Any]) -> tuple[int | None, int | None]:
    """Parse DuckDB's 'Scanning Files' ('X/Y') and 'Total Files Read' fields."""
    scanning_raw = extra_info.get("Scanning Files")
    if isinstance(scanning_raw, str):
        match = _SCANNING_FILES_PATTERN.match(scanning_raw)
        if match:
            return int(match.group(1)), int(match.group(2))

    total_read_raw = extra_info.get("Total Files Read")
    if total_read_raw is not None:
        try:
            read_count = int(str(total_read_raw).strip())
            return read_count, None
        except ValueError:
            pass
    return None, None


def _parse_filenames(extra_info: dict[str, Any]) -> list[str]:
    """Extract comma-separated Parquet filename list from extra_info."""
    raw = extra_info.get("Filename(s)")
    if not isinstance(raw, str) or not raw.strip():
        return []
    return [part.strip() for part in raw.split(",") if part.strip()]


def _extract_table_scans(node: dict[str, Any], out: list[TableScanStats]) -> None:
    """Recursively collect TABLE_SCAN operators from a DuckDB JSON plan tree."""
    if node.get("operator_type") == "TABLE_SCAN":
        extra_info = node.get("extra_info") or {}
        if not isinstance(extra_info, dict):
            extra_info = {}
        files_scanned, total_files = _parse_scanning_files(extra_info)
        table_name = extra_info.get("Table")
        out.append(
            TableScanStats(
                operator_name=str(node.get("operator_name") or "TABLE_SCAN"),
                table_name=str(table_name) if table_name is not None else None,
                rows_scanned=int(node.get("operator_rows_scanned") or 0),
                rows_emitted=int(node.get("operator_cardinality") or 0),
                files_scanned=files_scanned,
                total_files=total_files,
                file_filters=(
                    str(extra_info["File Filters"])
                    if extra_info.get("File Filters") is not None
                    else None
                ),
                pushdown_filters=(
                    str(extra_info["Filters"])
                    if extra_info.get("Filters") is not None
                    else None
                ),
                filenames=_parse_filenames(extra_info),
            )
        )

    for child in node.get("children") or []:
        if isinstance(child, dict):
            _extract_table_scans(child, out)


def _find_top_result_cardinality(plan_json: dict[str, Any]) -> int:
    """Return the cardinality emitted by the root query operator below EXPLAIN_ANALYZE."""
    children = plan_json.get("children") or []
    if not children:
        return int(plan_json.get("rows_returned") or 0)
    explain_node = children[0]
    inner_children = explain_node.get("children") or []
    if inner_children:
        return int(inner_children[0].get("operator_cardinality") or 0)
    return int(explain_node.get("operator_cardinality") or 0)


def explain_analyze_query(
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    *,
    include_text: bool = True,
) -> ExplainAnalyzeReport:
    """Execute EXPLAIN (ANALYZE, FORMAT JSON) and extract scan & pruning metrics."""
    normalized_sql = _strip_trailing_semicolon(sql)
    json_rows = conn.execute(
        f"EXPLAIN (ANALYZE, FORMAT JSON) {normalized_sql}"
    ).fetchall()
    if not json_rows or len(json_rows[0]) < 2:
        raise RuntimeError("DuckDB EXPLAIN (ANALYZE, FORMAT JSON) returned no plan.")

    raw_plan = json.loads(json_rows[0][1])
    table_scans: list[TableScanStats] = []
    _extract_table_scans(raw_plan, table_scans)

    plan_text = ""
    if include_text:
        text_rows = conn.execute(f"EXPLAIN ANALYZE {normalized_sql}").fetchall()
        if text_rows and len(text_rows[0]) >= 2:
            plan_text = str(text_rows[0][1])

    latency_seconds = float(raw_plan.get("latency") or 0.0)
    return ExplainAnalyzeReport(
        sql=normalized_sql,
        latency_ms=latency_seconds * 1000.0,
        cumulative_rows_scanned=int(raw_plan.get("cumulative_rows_scanned") or 0),
        result_cardinality=_find_top_result_cardinality(raw_plan),
        table_scans=table_scans,
        plan_text=plan_text,
        raw_plan=raw_plan,
    )


def verify_pruning_for_query(
    conn: duckdb.DuckDBPyConnection,
    *,
    target_name: str,
    baseline_sql: str,
    pruned_sql: str,
    predicate: str,
) -> PruningVerificationResult:
    """Compare unfiltered vs. filtered plans to verify Parquet/row-group pruning."""
    baseline_report = explain_analyze_query(conn, baseline_sql, include_text=False)
    pruned_report = explain_analyze_query(conn, pruned_sql, include_text=False)

    unfiltered_scanned = sum(scan.rows_scanned for scan in baseline_report.table_scans)
    filtered_scanned = sum(scan.rows_scanned for scan in pruned_report.table_scans)
    if unfiltered_scanned == 0:
        unfiltered_scanned = baseline_report.cumulative_rows_scanned
    if filtered_scanned == 0:
        filtered_scanned = pruned_report.cumulative_rows_scanned

    files_scanned = pruned_report.total_files_scanned
    total_files = pruned_report.total_files_available
    if total_files is None and baseline_report.total_files_scanned is not None:
        total_files = baseline_report.total_files_scanned

    file_pruned = (
        files_scanned is not None
        and total_files is not None
        and total_files > 0
        and files_scanned < total_files
    )
    row_pruned = unfiltered_scanned > 0 and filtered_scanned < unfiltered_scanned

    scan_reduction = (
        max(0.0, 1.0 - (filtered_scanned / unfiltered_scanned))
        if unfiltered_scanned > 0
        else 0.0
    )
    file_reduction = (
        max(0.0, 1.0 - (files_scanned / total_files))
        if files_scanned is not None and total_files is not None and total_files > 0
        else None
    )

    return PruningVerificationResult(
        target_name=target_name,
        predicate=predicate,
        unfiltered_rows_scanned=unfiltered_scanned,
        filtered_rows_scanned=filtered_scanned,
        filtered_rows_returned=pruned_report.result_cardinality,
        files_scanned=files_scanned,
        total_files=total_files,
        partition_or_row_group_pruned=bool(file_pruned or row_pruned),
        scan_reduction_ratio=scan_reduction,
        file_reduction_ratio=file_reduction,
        latency_ms=pruned_report.latency_ms,
    )


def verify_warehouse_pruning(
    conn: duckdb.DuckDBPyConnection,
    *,
    target: str = "aws_cur_parquet_vw",
    billing_month: str,
) -> PruningVerificationResult:
    """Verify Hive-partition or row-group pruning on an allowlisted warehouse relation."""
    if target not in _ALLOWED_PRUNING_TARGETS:
        allowed = ", ".join(sorted(_ALLOWED_PRUNING_TARGETS))
        raise ValueError(f"Unsupported pruning target '{target}'. Expected one of: {allowed}.")
    if not _BILLING_MONTH_PATTERN.match(billing_month):
        raise ValueError(
            f"Invalid billing_month '{billing_month}'. Expected YYYY-MM format."
        )

    agg_expr, partition_col = _ALLOWED_PRUNING_TARGETS[target]
    baseline_sql = f"SELECT {agg_expr} FROM {target}"
    predicate = f"{partition_col} = '{billing_month}'"
    pruned_sql = f"SELECT {agg_expr} FROM {target} WHERE {predicate}"

    return verify_pruning_for_query(
        conn,
        target_name=target,
        baseline_sql=baseline_sql,
        pruned_sql=pruned_sql,
        predicate=predicate,
    )
