"""Canonical FOCUS 1.0 schema definitions, taxonomy mappings, and validators."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

import pandas as pd

FOCUS_SPEC_VERSION = "1.0"

FOCUS_1_0_COLUMNS: tuple[str, ...] = (
    "ChargeId",
    "ProviderName",
    "PublisherName",
    "BillingAccountId",
    "BillingAccountName",
    "BillingPeriodStart",
    "ChargePeriodStart",
    "ChargeDate",
    "BillingMonth",
    "ChargeCategory",
    "PricingCategory",
    "ServiceCategory",
    "ServiceSubcategory",
    "ServiceName",
    "ResourceId",
    "ResourceName",
    "RegionId",
    "RegionName",
    "ConsumedQuantity",
    "ConsumedUnit",
    "BilledCost",
    "EffectiveCost",
    "BillingCurrency",
    "Environment",
    "ProjectId",
    "Tags",
)

FOCUS_1_0_REQUIRED_COLUMNS: tuple[str, ...] = (
    "ChargeId",
    "ProviderName",
    "PublisherName",
    "BillingAccountId",
    "BillingPeriodStart",
    "ChargePeriodStart",
    "ChargeDate",
    "BillingMonth",
    "ChargeCategory",
    "PricingCategory",
    "ServiceCategory",
    "ServiceSubcategory",
    "ServiceName",
    "ResourceId",
    "RegionId",
    "ConsumedQuantity",
    "ConsumedUnit",
    "BilledCost",
    "EffectiveCost",
    "BillingCurrency",
)

FOCUS_CHARGE_CATEGORIES: tuple[str, ...] = (
    "Usage",
    "Purchase",
    "Tax",
    "Credit",
    "Adjustment",
)

FOCUS_PRICING_CATEGORIES: tuple[str, ...] = (
    "Standard",
    "Committed",
    "Dynamic",
    "Other",
)

FOCUS_SERVICE_CATEGORIES: tuple[str, ...] = (
    "Compute",
    "Storage",
    "Databases",
    "Networking",
    "Analytics",
    "AI and Machine Learning",
    "Security",
    "Management and Governance",
    "Other",
)

PUBLISHER_BY_PROVIDER: dict[str, str] = {
    "AWS": "Amazon Web Services",
    "Azure": "Microsoft",
    "GCP": "Google",
}

# Maps (ProviderName, raw ServiceName) -> (FOCUS ServiceCategory, unified ServiceSubcategory)
SERVICE_TAXONOMY: dict[tuple[str, str], tuple[str, str]] = {
    # AWS CUR services
    ("AWS", "AmazonEC2"): ("Compute", "Virtual Machine"),
    ("AWS", "EC2"): ("Compute", "Virtual Machine"),
    ("AWS", "AWSLambda"): ("Compute", "Serverless Compute"),
    ("AWS", "Lambda"): ("Compute", "Serverless Compute"),
    ("AWS", "AmazonEKS"): ("Compute", "Container Orchestration"),
    ("AWS", "EKS"): ("Compute", "Container Orchestration"),
    ("AWS", "AmazonS3"): ("Storage", "Object Storage"),
    ("AWS", "S3"): ("Storage", "Object Storage"),
    ("AWS", "AmazonRDS"): ("Databases", "Managed Relational Database"),
    ("AWS", "RDS"): ("Databases", "Managed Relational Database"),
    ("AWS", "AmazonRedshift"): ("Analytics", "Data Warehouse & Analytics"),
    ("AWS", "Redshift"): ("Analytics", "Data Warehouse & Analytics"),
    # Azure Billing services
    ("Azure", "Virtual Machines"): ("Compute", "Virtual Machine"),
    ("Azure", "Azure Kubernetes Service"): ("Compute", "Container Orchestration"),
    ("Azure", "Azure Functions"): ("Compute", "Serverless Compute"),
    ("Azure", "Storage"): ("Storage", "Object Storage"),
    ("Azure", "Azure SQL Database"): ("Databases", "Managed Relational Database"),
    ("Azure", "Azure Databricks"): ("Analytics", "Data Warehouse & Analytics"),
    ("Azure", "Bandwidth"): ("Networking", "Data Transfer"),
    # GCP services (canonical dataset interoperability)
    ("GCP", "Compute Engine"): ("Compute", "Virtual Machine"),
    ("GCP", "Google Kubernetes Engine"): ("Compute", "Container Orchestration"),
    ("GCP", "Cloud Storage"): ("Storage", "Object Storage"),
    ("GCP", "Cloud SQL"): ("Databases", "Managed Relational Database"),
    ("GCP", "BigQuery"): ("Analytics", "Data Warehouse & Analytics"),
}

FALLBACK_CATEGORY_KEYWORDS: tuple[tuple[str, tuple[str, str]], ...] = (
    ("virtual machine", ("Compute", "Virtual Machine")),
    ("compute", ("Compute", "Virtual Machine")),
    ("kubernetes", ("Compute", "Container Orchestration")),
    ("container", ("Compute", "Container Orchestration")),
    ("serverless", ("Compute", "Serverless Compute")),
    ("storage", ("Storage", "Object Storage")),
    ("database", ("Databases", "Managed Relational Database")),
    ("sql", ("Databases", "Managed Relational Database")),
    ("analytics", ("Analytics", "Data Warehouse & Analytics")),
    ("databricks", ("Analytics", "Data Warehouse & Analytics")),
    ("network", ("Networking", "Data Transfer")),
    ("bandwidth", ("Networking", "Data Transfer")),
)

UNIT_NORMALIZATION_MAP: dict[str, str] = {
    "hrs": "Hours",
    "hr": "Hours",
    "hour": "Hours",
    "hours": "Hours",
    "gb-mo": "GB-Months",
    "gb-month": "GB-Months",
    "gb-months": "GB-Months",
    "gb": "GB",
    "gb-sec": "GB-Seconds",
    "gb-second": "GB-Seconds",
    "gb-seconds": "GB-Seconds",
    "dbus": "DBUs",
    "dbu": "DBUs",
}

REGION_NAME_MAP: dict[str, str] = {
    "us-east-1": "US East (N. Virginia)",
    "us-west-2": "US West (Oregon)",
    "ap-south-1": "Asia Pacific (Mumbai)",
    "eu-west-1": "Europe (Ireland)",
    "eastus": "East US",
    "westus2": "West US 2",
    "centralindia": "Central India",
    "westeurope": "West Europe",
    "us-central1": "Iowa (us-central1)",
}

AWS_CHARGE_CATEGORY_MAP: dict[str, str] = {
    "Usage": "Usage",
    "SavingsPlanCoveredUsage": "Usage",
    "DiscountedUsage": "Usage",
    "RIFee": "Purchase",
    "Fee": "Purchase",
    "Tax": "Tax",
    "Credit": "Credit",
    "Refund": "Credit",
}

AWS_PRICING_CATEGORY_MAP: dict[str, str] = {
    "Usage": "Standard",
    "SavingsPlanCoveredUsage": "Committed",
    "DiscountedUsage": "Committed",
    "SpotUsage": "Dynamic",
}

AZURE_PRICING_CATEGORY_MAP: dict[str, str] = {
    "OnDemand": "Standard",
    "Reservation": "Committed",
    "SavingsPlan": "Committed",
    "Spot": "Dynamic",
}


@dataclass(frozen=True)
class FocusValidationReport:
    """Validation summary for a FOCUS 1.0 normalized dataset."""

    is_valid: bool
    row_count: int
    missing_columns: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of FOCUS validation checks."""
        return {
            "is_valid": self.is_valid,
            "row_count": self.row_count,
            "missing_columns": list(self.missing_columns),
            "errors": list(self.errors),
            "warnings": list(self.warnings),
        }


def map_service_taxonomy(
    provider_name: str,
    raw_service_name: str | None,
    raw_subcategory: str | None = None,
) -> tuple[str, str]:
    """Map provider service identifiers to unified FOCUS 1.0 ServiceCategory and Subcategory."""
    provider = str(provider_name or "").strip()
    service = str(raw_service_name or "").strip()

    direct = SERVICE_TAXONOMY.get((provider, service))
    if direct is not None:
        return direct

    combined_lower = f"{service} {raw_subcategory or ''}".lower()
    for keyword, mapping in FALLBACK_CATEGORY_KEYWORDS:
        if keyword in combined_lower:
            return mapping

    return ("Other", service or "Uncategorized")


def normalize_consumed_unit(raw_unit: str | None) -> str:
    """Normalize provider billing units into consistent FOCUS ConsumedUnit labels."""
    text = str(raw_unit or "").strip()
    if not text:
        return "Units"
    return UNIT_NORMALIZATION_MAP.get(text.lower(), text)


def normalize_region_name(region_id: str | None) -> str:
    """Return a human-readable region name for a cloud RegionId."""
    cleaned = str(region_id or "").strip()
    if not cleaned:
        return "Global"
    return REGION_NAME_MAP.get(cleaned.lower(), cleaned)


def normalize_currency_code(raw_currency: Any, default: str = "USD") -> str:
    """Normalize currency codes to uppercase ISO strings with fallback for blanks."""
    if raw_currency is None or pd.isna(raw_currency):
        return default
    cleaned = str(raw_currency).strip().upper()
    return cleaned or default


def normalize_charge_category(provider_name: str, raw_charge_type: str | None) -> str:
    """Normalize provider line item / pricing type to a FOCUS ChargeCategory."""
    raw = str(raw_charge_type or "").strip()
    if provider_name == "AWS":
        return AWS_CHARGE_CATEGORY_MAP.get(raw, "Usage")
    lowered = raw.lower()
    if lowered == "refund":
        return "Credit"
    if lowered in {"tax", "credit", "purchase", "adjustment"}:
        return lowered.title()
    return "Usage"


def normalize_pricing_category(provider_name: str, raw_pricing_model: str | None) -> str:
    """Normalize provider pricing descriptors into FOCUS PricingCategory."""
    raw = str(raw_pricing_model or "").strip()
    if provider_name == "AWS":
        return AWS_PRICING_CATEGORY_MAP.get(raw, "Standard")
    if provider_name == "Azure":
        return AZURE_PRICING_CATEGORY_MAP.get(raw, "Standard")
    return "Standard"


def sql_quote(value: str) -> str:
    """Escape a string literal safely for SQL generation."""
    return "'" + value.replace("'", "''") + "'"


def build_sql_case_expression(
    column_expr: str,
    mapping: Mapping[str, str],
    *,
    default_expr: str,
    case_insensitive: bool = False,
) -> str:
    """Build a deterministic SQL CASE expression from a Python mapping."""
    target_expr = f"LOWER(TRIM(CAST({column_expr} AS VARCHAR)))" if case_insensitive else f"TRIM(CAST({column_expr} AS VARCHAR))"
    clauses: list[str] = ["CASE"]
    for raw_key, mapped_val in mapping.items():
        key_val = raw_key.lower() if case_insensitive else raw_key
        clauses.append(f"    WHEN {target_expr} = {sql_quote(key_val)} THEN {sql_quote(mapped_val)}")
    clauses.append(f"    ELSE {default_expr}")
    clauses.append("END")
    return "\n".join(clauses)


def validate_focus_dataframe(df: pd.DataFrame) -> FocusValidationReport:
    """Validate that a Pandas DataFrame conforms to the FOCUS 1.0 schema contract."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected pandas DataFrame, got {type(df).__name__}.")

    missing_cols = [col for col in FOCUS_1_0_REQUIRED_COLUMNS if col not in df.columns]
    errors: list[str] = []
    warnings: list[str] = []

    if missing_cols:
        errors.append(f"Missing required FOCUS 1.0 columns: {', '.join(missing_cols)}.")

    if df.empty:
        errors.append("FOCUS 1.0 dataset contains 0 rows.")

    if not missing_cols and not df.empty:
        for col in ("ChargeId", "ProviderName", "BillingAccountId", "ServiceCategory", "ServiceName"):
            if bool(df[col].isna().any()) or bool((df[col].astype(str).str.strip() == "").any()):
                errors.append(f"FOCUS column '{col}' contains null or blank values.")

        if bool(df["ChargeId"].duplicated().any()):
            errors.append("FOCUS column 'ChargeId' contains duplicate identifiers.")

        credit_or_adj_mask = df["ChargeCategory"].isin({"Credit", "Adjustment"})
        for cost_col in ("BilledCost", "EffectiveCost", "ConsumedQuantity"):
            numeric_vals = pd.to_numeric(df[cost_col], errors="coerce")
            if bool(numeric_vals.isna().any()):
                errors.append(f"FOCUS numeric column '{cost_col}' contains non-numeric values.")
            elif cost_col == "ConsumedQuantity":
                if bool((numeric_vals < 0).any()):
                    errors.append(f"FOCUS column '{cost_col}' contains negative values.")
            else:
                disallowed_neg = (numeric_vals < 0) & (~credit_or_adj_mask)
                if bool(disallowed_neg.any()):
                    errors.append(
                        f"FOCUS column '{cost_col}' contains negative values outside Credit/Adjustment rows."
                    )

        negative_credit_mask = credit_or_adj_mask & (
            (pd.to_numeric(df["BilledCost"], errors="coerce") < 0)
            | (pd.to_numeric(df["EffectiveCost"], errors="coerce") < 0)
        )
        neg_credit_count = int(negative_credit_mask.sum())
        if neg_credit_count > 0:
            warnings.append(
                f"{neg_credit_count} Credit/Adjustment row(s) contain negative cost offsets."
            )

        invalid_charge_cats = set(df["ChargeCategory"].dropna().unique()) - set(FOCUS_CHARGE_CATEGORIES)
        if invalid_charge_cats:
            errors.append(f"Invalid ChargeCategory values: {sorted(invalid_charge_cats)}.")

        invalid_pricing_cats = set(df["PricingCategory"].dropna().unique()) - set(FOCUS_PRICING_CATEGORIES)
        if invalid_pricing_cats:
            errors.append(f"Invalid PricingCategory values: {sorted(invalid_pricing_cats)}.")

        invalid_svc_cats = set(df["ServiceCategory"].dropna().unique()) - set(FOCUS_SERVICE_CATEGORIES)
        if invalid_svc_cats:
            errors.append(f"Invalid ServiceCategory values: {sorted(invalid_svc_cats)}.")

        other_count = int((df["ServiceCategory"] == "Other").sum())
        if other_count > 0:
            warnings.append(
                f"{other_count} row(s) fell back to ServiceCategory='Other' during taxonomy mapping."
            )

    return FocusValidationReport(
        is_valid=len(errors) == 0,
        row_count=len(df),
        missing_columns=missing_cols,
        errors=errors,
        warnings=warnings,
    )
