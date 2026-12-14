"""Obfuscated mock AWS CUR and Azure billing dataset generators for Week 1 ingestion."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import numpy as np
import pandas as pd

DEFAULT_RAW_DATASETS_DIR: Path = Path("data") / "raw"

_AWS_SERVICES: tuple[tuple[str, str, str, str, float, float], ...] = (
    ("AmazonEC2", "Compute Instance", "BoxUsage:m6i.large", "Hrs", 0.096, 24.0),
    ("AmazonS3", "Storage", "TimedStorage-ByteHrs", "GB-Mo", 0.023, 2500.0),
    ("AmazonRDS", "Database", "InstanceUsage:db.r6g.large", "Hrs", 0.26, 24.0),
    ("AWSLambda", "Serverless", "Lambda-GB-Second", "GB-Sec", 0.00001667, 50000.0),
    ("AmazonEKS", "Container Orchestration", "AmazonEKS-Hours:perCluster", "Hrs", 0.10, 24.0),
    ("AmazonRedshift", "Analytics", "NodeUsage:ra3.xlplus", "Hrs", 1.086, 24.0),
)

_AZURE_SERVICES: tuple[tuple[str, str, str, str, float, float], ...] = (
    ("Virtual Machines", "D-Series v5", "D4s v5", "Hours", 0.192, 24.0),
    ("Storage", "Blob Storage", "Hot LRS Data Stored", "GB", 0.0184, 3000.0),
    ("Azure SQL Database", "General Purpose", "Compute Gen5 4 vCore", "Hours", 0.51, 24.0),
    ("Azure Kubernetes Service", "Control Plane", "Standard Tier Cluster", "Hours", 0.10, 24.0),
    ("Azure Databricks", "All-Purpose Compute", "Standard_DS3_v2 DBU", "DBUs", 0.40, 48.0),
    ("Bandwidth", "Data Transfer", "Zone 1 Data Transfer Out", "GB", 0.087, 400.0),
)

_AWS_REGIONS: tuple[str, ...] = ("us-east-1", "us-west-2", "ap-south-1", "eu-west-1")
_AZURE_REGIONS: tuple[str, ...] = ("eastus", "westus2", "centralindia", "westeurope")
_ENVIRONMENTS: tuple[str, ...] = ("production", "staging", "analytics", "shared-infra")
_COST_CENTERS: tuple[str, ...] = ("cc-platform", "cc-data-eng", "cc-saas-core", "cc-ml")


@dataclass(frozen=True)
class GeneratedDatasetsResult:
    """Summary metadata for generated obfuscated AWS CUR and Azure billing CSVs."""

    aws_csv_path: Path
    azure_csv_path: Path
    aws_rows: int
    azure_rows: int
    seed: int


def _obfuscate_token(prefix: str, value: str) -> str:
    """Return a deterministic, non-reversible obfuscated identifier."""
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:10]
    return f"{prefix}-{digest}"


def _build_date_window(
    rng: np.random.Generator,
    rows: int,
    start_date: str,
    num_days: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Generate sorted or randomized billing dates and month boundaries."""
    base = np.datetime64(start_date, "D")
    day_offsets = rng.integers(0, max(1, num_days), size=rows)
    usage_dates = base + day_offsets.astype("timedelta64[D]")
    usage_date_str = np.datetime_as_string(usage_dates, unit="D")
    month_str = np.array([d[:7] for d in usage_date_str], dtype=object)
    period_start = np.array([f"{m}-01T00:00:00Z" for m in month_str], dtype=object)
    return usage_date_str, period_start, month_str


def iter_mock_aws_cur_chunks(
    total_rows: int,
    *,
    chunk_size: int = 100_000,
    seed: int = 42,
    start_date: str = "2026-09-01",
    num_days: int = 90,
) -> Iterator[pd.DataFrame]:
    """Yield obfuscated mock AWS Cost & Usage Report (CUR) chunks."""
    if total_rows < 0 or chunk_size <= 0:
        raise ValueError("total_rows must be >= 0 and chunk_size must be > 0.")

    rng = np.random.default_rng(seed)
    account_pool = np.array(
        [_obfuscate_token("aws-acct", f"payer-{i}") for i in range(1, 9)],
        dtype=object,
    )
    resource_pool = np.array(
        [_obfuscate_token("i-obf", f"aws-res-{i}") for i in range(1, 501)],
        dtype=object,
    )
    project_pool = np.array(
        [_obfuscate_token("proj", f"team-workload-{i}") for i in range(1, 21)],
        dtype=object,
    )

    generated = 0
    while generated < total_rows:
        n = min(chunk_size, total_rows - generated)
        svc_idx = rng.integers(0, len(_AWS_SERVICES), size=n)
        reg_idx = rng.integers(0, len(_AWS_REGIONS), size=n)
        env_idx = rng.integers(0, len(_ENVIRONMENTS), size=n)
        cc_idx = rng.integers(0, len(_COST_CENTERS), size=n)
        acct_idx = rng.integers(0, len(account_pool), size=n)
        res_idx = rng.integers(0, len(resource_pool), size=n)
        proj_idx = rng.integers(0, len(project_pool), size=n)

        usage_date_str, period_start, _ = _build_date_window(rng, n, start_date, num_days)

        product_codes = np.array([_AWS_SERVICES[i][0] for i in svc_idx], dtype=object)
        product_families = np.array([_AWS_SERVICES[i][1] for i in svc_idx], dtype=object)
        usage_types = np.array([_AWS_SERVICES[i][2] for i in svc_idx], dtype=object)
        units = np.array([_AWS_SERVICES[i][3] for i in svc_idx], dtype=object)
        unit_prices = np.array([_AWS_SERVICES[i][4] for i in svc_idx], dtype=np.float64)
        base_qty = np.array([_AWS_SERVICES[i][5] for i in svc_idx], dtype=np.float64)

        usage_amount = np.round(base_qty * rng.uniform(0.15, 1.85, size=n), 4)
        unblended_cost = np.round(usage_amount * unit_prices * rng.uniform(0.85, 1.25, size=n), 6)
        blended_cost = np.round(unblended_cost * rng.uniform(0.92, 1.02, size=n), 6)

        row_ids = np.arange(generated, generated + n, dtype=np.int64)
        line_item_ids = np.array(
            [f"cur-{seed}-{rid:010d}" for rid in row_ids],
            dtype=object,
        )

        yield pd.DataFrame(
            {
                "identity/LineItemId": line_item_ids,
                "bill/BillingPeriodStartDate": period_start,
                "bill/PayerAccountId": np.full(n, account_pool[0], dtype=object),
                "lineItem/UsageAccountId": account_pool[acct_idx],
                "lineItem/UsageStartDate": np.array(
                    [f"{d}T00:00:00Z" for d in usage_date_str], dtype=object
                ),
                "lineItem/LineItemType": np.where(
                    rng.random(n) < 0.96, "Usage", "SavingsPlanCoveredUsage"
                ),
                "lineItem/ProductCode": product_codes,
                "product/ProductFamily": product_families,
                "lineItem/UsageType": usage_types,
                "lineItem/ResourceId": resource_pool[res_idx],
                "product/region": np.array(_AWS_REGIONS, dtype=object)[reg_idx],
                "lineItem/UsageAmount": usage_amount,
                "pricing/unit": units,
                "lineItem/UnblendedCost": unblended_cost,
                "lineItem/BlendedCost": blended_cost,
                "lineItem/CurrencyCode": np.full(n, "USD", dtype=object),
                "resourceTags/user:Environment": np.array(_ENVIRONMENTS, dtype=object)[env_idx],
                "resourceTags/user:Project": project_pool[proj_idx],
                "resourceTags/user:CostCenter": np.array(_COST_CENTERS, dtype=object)[cc_idx],
            }
        )
        generated += n


def iter_mock_azure_billing_chunks(
    total_rows: int,
    *,
    chunk_size: int = 100_000,
    seed: int = 42,
    start_date: str = "2026-09-01",
    num_days: int = 90,
) -> Iterator[pd.DataFrame]:
    """Yield obfuscated mock Azure Enterprise/MCA billing chunks."""
    if total_rows < 0 or chunk_size <= 0:
        raise ValueError("total_rows must be >= 0 and chunk_size must be > 0.")

    rng = np.random.default_rng(seed + 10_000)
    sub_pool = np.array(
        [_obfuscate_token("az-sub", f"subscription-{i}") for i in range(1, 7)],
        dtype=object,
    )
    rg_pool = np.array(
        [_obfuscate_token("rg-obf", f"resource-group-{i}") for i in range(1, 31)],
        dtype=object,
    )
    res_pool = np.array(
        [_obfuscate_token("az-res", f"azure-res-{i}") for i in range(1, 451)],
        dtype=object,
    )
    project_pool = np.array(
        [_obfuscate_token("proj", f"team-workload-{i}") for i in range(1, 21)],
        dtype=object,
    )

    generated = 0
    while generated < total_rows:
        n = min(chunk_size, total_rows - generated)
        svc_idx = rng.integers(0, len(_AZURE_SERVICES), size=n)
        reg_idx = rng.integers(0, len(_AZURE_REGIONS), size=n)
        env_idx = rng.integers(0, len(_ENVIRONMENTS), size=n)
        sub_idx = rng.integers(0, len(sub_pool), size=n)
        rg_idx = rng.integers(0, len(rg_pool), size=n)
        res_idx = rng.integers(0, len(res_pool), size=n)
        proj_idx = rng.integers(0, len(project_pool), size=n)

        usage_date_str, period_start, _ = _build_date_window(rng, n, start_date, num_days)

        meter_categories = np.array([_AZURE_SERVICES[i][0] for i in svc_idx], dtype=object)
        meter_subcategories = np.array([_AZURE_SERVICES[i][1] for i in svc_idx], dtype=object)
        meter_names = np.array([_AZURE_SERVICES[i][2] for i in svc_idx], dtype=object)
        units = np.array([_AZURE_SERVICES[i][3] for i in svc_idx], dtype=object)
        unit_prices = np.array([_AZURE_SERVICES[i][4] for i in svc_idx], dtype=np.float64)
        base_qty = np.array([_AZURE_SERVICES[i][5] for i in svc_idx], dtype=np.float64)

        quantity = np.round(base_qty * rng.uniform(0.15, 1.85, size=n), 4)
        effective_price = np.round(unit_prices * rng.uniform(0.82, 1.15, size=n), 6)
        cost = np.round(quantity * effective_price, 6)

        envs = np.array(_ENVIRONMENTS, dtype=object)[env_idx]
        projs = project_pool[proj_idx]
        tags = np.array(
            [f'{{"env":"{e}","project":"{p}"}}' for e, p in zip(envs, projs)],
            dtype=object,
        )

        row_ids = np.arange(generated, generated + n, dtype=np.int64)
        record_ids = np.array([f"az-{seed}-{rid:010d}" for rid in row_ids], dtype=object)

        yield pd.DataFrame(
            {
                "BillingRecordId": record_ids,
                "SubscriptionId": sub_pool[sub_idx],
                "SubscriptionName": np.array(
                    [f"FinOps-{s}" for s in sub_pool[sub_idx]], dtype=object
                ),
                "BillingPeriodStartDate": np.array([p[:10] for p in period_start], dtype=object),
                "Date": usage_date_str,
                "MeterCategory": meter_categories,
                "MeterSubCategory": meter_subcategories,
                "MeterName": meter_names,
                "ResourceGroup": rg_pool[rg_idx],
                "ResourceId": res_pool[res_idx],
                "ResourceLocation": np.array(_AZURE_REGIONS, dtype=object)[reg_idx],
                "Quantity": quantity,
                "UnitOfMeasure": units,
                "EffectivePrice": effective_price,
                "CostInBillingCurrency": cost,
                "BillingCurrency": np.full(n, "USD", dtype=object),
                "PricingModel": np.where(rng.random(n) < 0.90, "OnDemand", "Reservation"),
                "Tags": tags,
            }
        )
        generated += n


def generate_mock_billing_datasets(
    output_dir: str | Path = DEFAULT_RAW_DATASETS_DIR,
    *,
    aws_rows: int = 100_000,
    azure_rows: int = 100_000,
    chunk_size: int = 50_000,
    seed: int = 42,
    aws_filename: str = "mock_aws_cur.csv",
    azure_filename: str = "mock_azure_billing.csv",
) -> GeneratedDatasetsResult:
    """Write obfuscated mock AWS CUR and Azure billing datasets to CSV files in chunks."""
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    aws_path = out_path / aws_filename
    azure_path = out_path / azure_filename

    _write_chunks_to_csv(
        iter_mock_aws_cur_chunks(aws_rows, chunk_size=chunk_size, seed=seed),
        aws_path,
    )
    _write_chunks_to_csv(
        iter_mock_azure_billing_chunks(azure_rows, chunk_size=chunk_size, seed=seed),
        azure_path,
    )

    return GeneratedDatasetsResult(
        aws_csv_path=aws_path,
        azure_csv_path=azure_path,
        aws_rows=aws_rows,
        azure_rows=azure_rows,
        seed=seed,
    )


def _write_chunks_to_csv(chunks: Iterator[pd.DataFrame], target_path: Path) -> None:
    """Stream DataFrame chunks to a CSV file without holding all rows in RAM."""
    wrote_header = False
    for chunk in chunks:
        chunk.to_csv(
            target_path,
            mode="a" if wrote_header else "w",
            header=not wrote_header,
            index=False,
            encoding="utf-8",
        )
        wrote_header = True
    if not wrote_header:
        target_path.write_text("", encoding="utf-8")
