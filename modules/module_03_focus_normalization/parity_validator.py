"""Cross-cloud parity and FOCUS 1.0 reconciliation validator."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import duckdb


@dataclass(frozen=True)
class CrossCloudParityReport:
    """Validation report verifying FOCUS reconciliation and AWS EC2 vs Azure VM parity."""

    is_valid: bool
    reconciliation: dict[str, Any] = field(default_factory=dict)
    compute_parity: dict[str, Any] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of parity checks."""
        return {
            "is_valid": self.is_valid,
            "reconciliation": dict(self.reconciliation),
            "compute_parity": dict(self.compute_parity),
            "errors": list(self.errors),
            "warnings": list(self.warnings),
        }


def validate_cross_cloud_parity(
    conn: duckdb.DuckDBPyConnection,
    *,
    focus_table: str = "focus_cost_and_usage",
    aws_raw_table: str = "aws_cur_raw",
    azure_raw_table: str = "azure_billing_raw",
    cost_tolerance: float = 0.01,
) -> CrossCloudParityReport:
    """Verify FOCUS cost reconciliation and cross-cloud parity (AWS EC2 vs Azure VMs)."""
    existing_tables = {
        row[0]
        for row in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main';"
        ).fetchall()
    }
    if focus_table not in existing_tables:
        raise ValueError(f"FOCUS table '{focus_table}' does not exist in DuckDB.")

    errors: list[str] = []
    warnings: list[str] = []

    raw_rows = 0
    raw_billed = 0.0
    raw_effective = 0.0

    if aws_raw_table in existing_tables:
        aws_stats = conn.execute(
            f"""
            SELECT
                COUNT(*),
                COALESCE(SUM(CAST("lineItem/UnblendedCost" AS DOUBLE)), 0.0),
                COALESCE(SUM(CAST(COALESCE("lineItem/BlendedCost", "lineItem/UnblendedCost") AS DOUBLE)), 0.0)
            FROM {aws_raw_table};
            """
        ).fetchone()
        raw_rows += int(aws_stats[0])
        raw_billed += float(aws_stats[1])
        raw_effective += float(aws_stats[2])

    if azure_raw_table in existing_tables:
        az_stats = conn.execute(
            f"""
            SELECT
                COUNT(*),
                COALESCE(SUM(CAST("CostInBillingCurrency" AS DOUBLE)), 0.0),
                COALESCE(SUM(CAST("CostInBillingCurrency" AS DOUBLE)), 0.0)
            FROM {azure_raw_table};
            """
        ).fetchone()
        raw_rows += int(az_stats[0])
        raw_billed += float(az_stats[1])
        raw_effective += float(az_stats[2])

    focus_stats = conn.execute(
        f"""
        SELECT
            COUNT(*),
            COALESCE(SUM(BilledCost), 0.0),
            COALESCE(SUM(EffectiveCost), 0.0),
            SUM(CASE WHEN BilledCost < 0 OR EffectiveCost < 0 OR ConsumedQuantity < 0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN ChargeId IS NULL OR BillingAccountId IS NULL OR ResourceId IS NULL THEN 1 ELSE 0 END)
        FROM {focus_table};
        """
    ).fetchone()

    focus_rows = int(focus_stats[0])
    focus_billed = float(focus_stats[1])
    focus_effective = float(focus_stats[2])
    negative_rows = int(focus_stats[3] or 0)
    null_key_rows = int(focus_stats[4] or 0)

    billed_diff = abs(focus_billed - raw_billed)
    effective_diff = abs(focus_effective - raw_effective)

    if focus_rows != raw_rows:
        errors.append(
            f"Row count mismatch between {focus_table} ({focus_rows}) and raw staging ({raw_rows})."
        )
    if billed_diff > cost_tolerance:
        errors.append(
            f"BilledCost reconciliation drift {billed_diff:.4f} exceeds tolerance {cost_tolerance}."
        )
    if effective_diff > cost_tolerance:
        errors.append(
            f"EffectiveCost reconciliation drift {effective_diff:.4f} exceeds tolerance {cost_tolerance}."
        )
    if negative_rows > 0:
        errors.append(f"Found {negative_rows} row(s) with negative cost or quantity.")
    if null_key_rows > 0:
        errors.append(f"Found {null_key_rows} row(s) with NULL FOCUS identifier fields.")

    reconciliation = {
        "raw_rows": raw_rows,
        "focus_rows": focus_rows,
        "raw_billed_cost": round(raw_billed, 4),
        "focus_billed_cost": round(focus_billed, 4),
        "billed_cost_diff": round(billed_diff, 6),
        "raw_effective_cost": round(raw_effective, 4),
        "focus_effective_cost": round(focus_effective, 4),
        "effective_cost_diff": round(effective_diff, 6),
        "negative_rows": negative_rows,
        "null_key_rows": null_key_rows,
    }

    # Cross-cloud Compute VM parity check: AWS AmazonEC2 vs Azure Virtual Machines
    compute_rows = conn.execute(
        f"""
        SELECT
            ProviderName,
            ServiceName,
            ServiceCategory,
            ServiceSubcategory,
            ConsumedUnit,
            ChargeCategory,
            COUNT(*) AS line_items,
            COUNT(DISTINCT ResourceId) AS distinct_resources,
            ROUND(SUM(ConsumedQuantity), 4) AS total_hours,
            ROUND(SUM(BilledCost), 4) AS total_billed_cost,
            ROUND(SUM(EffectiveCost), 4) AS total_effective_cost,
            ROUND(SUM(EffectiveCost) / NULLIF(SUM(ConsumedQuantity), 0), 6) AS avg_effective_hourly_rate
        FROM {focus_table}
        WHERE (ProviderName = 'AWS' AND ServiceName = 'AmazonEC2')
           OR (ProviderName = 'Azure' AND ServiceName = 'Virtual Machines')
        GROUP BY
            ProviderName,
            ServiceName,
            ServiceCategory,
            ServiceSubcategory,
            ConsumedUnit,
            ChargeCategory
        ORDER BY ProviderName;
        """
    ).fetchall()

    compute_profiles: list[dict[str, Any]] = []
    seen_providers: set[str] = set()
    for row in compute_rows:
        provider_name = str(row[0])
        seen_providers.add(provider_name)
        profile = {
            "provider_name": provider_name,
            "service_name": str(row[1]),
            "service_category": str(row[2]),
            "service_subcategory": str(row[3]),
            "consumed_unit": str(row[4]),
            "charge_category": str(row[5]),
            "line_items": int(row[6]),
            "distinct_resources": int(row[7]),
            "total_hours": float(row[8] or 0.0),
            "total_billed_cost": float(row[9] or 0.0),
            "total_effective_cost": float(row[10] or 0.0),
            "avg_effective_hourly_rate": float(row[11] or 0.0),
        }
        compute_profiles.append(profile)

        if profile["service_category"] != "Compute":
            errors.append(
                f"{provider_name} {profile['service_name']} mapped to ServiceCategory={profile['service_category']!r}; expected 'Compute'."
            )
        if profile["service_subcategory"] != "Virtual Machine":
            errors.append(
                f"{provider_name} {profile['service_name']} mapped to ServiceSubcategory={profile['service_subcategory']!r}; expected 'Virtual Machine'."
            )
        if profile["consumed_unit"] != "Hours":
            errors.append(
                f"{provider_name} {profile['service_name']} normalized ConsumedUnit={profile['consumed_unit']!r}; expected 'Hours'."
            )

    if len(seen_providers) < 2:
        warnings.append(
            f"Cross-cloud compute parity checked {sorted(seen_providers)} only; both AWS EC2 and Azure VMs are needed for two-cloud comparison."
        )

    compute_parity = {
        "providers_verified": sorted(seen_providers),
        "uniform_service_category": all(p["service_category"] == "Compute" for p in compute_profiles),
        "uniform_service_subcategory": all(
            p["service_subcategory"] == "Virtual Machine" for p in compute_profiles
        ),
        "uniform_consumed_unit": all(p["consumed_unit"] == "Hours" for p in compute_profiles),
        "profiles": compute_profiles,
    }

    return CrossCloudParityReport(
        is_valid=len(errors) == 0,
        reconciliation=reconciliation,
        compute_parity=compute_parity,
        errors=errors,
        warnings=warnings,
    )
