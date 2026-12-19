"""FOCUS 1.0 normalization engine for Pandas DataFrames and DuckDB warehouse tables."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any

import duckdb
import pandas as pd

from .focus_schema import (
    AWS_CHARGE_CATEGORY_MAP,
    AWS_PRICING_CATEGORY_MAP,
    AZURE_PRICING_CATEGORY_MAP,
    FOCUS_1_0_COLUMNS,
    PUBLISHER_BY_PROVIDER,
    REGION_NAME_MAP,
    SERVICE_TAXONOMY,
    UNIT_NORMALIZATION_MAP,
    build_sql_case_expression,
    map_service_taxonomy,
    normalize_charge_category,
    normalize_consumed_unit,
    normalize_currency_code,
    normalize_pricing_category,
    normalize_region_name,
    sql_quote,
)


@dataclass(frozen=True)
class FocusNormalizationReport:
    """Execution summary for DuckDB FOCUS 1.0 normalization."""

    table_name: str
    total_rows: int
    aws_rows: int
    azure_rows: int
    total_billed_cost: float
    total_effective_cost: float
    service_categories: list[str] = field(default_factory=list)
    duration_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of the FOCUS normalization run."""
        return {
            "table_name": self.table_name,
            "total_rows": self.total_rows,
            "aws_rows": self.aws_rows,
            "azure_rows": self.azure_rows,
            "total_billed_cost": round(self.total_billed_cost, 4),
            "total_effective_cost": round(self.total_effective_cost, 4),
            "service_categories": list(self.service_categories),
            "duration_seconds": round(self.duration_seconds, 4),
        }


_AZURE_TAG_KEY_ALIASES: dict[str, tuple[str, ...]] = {
    "env": ("env", "environment"),
    "project": ("project", "project_id", "application"),
}


def _extract_azure_tag(raw_tags: Any, key: str, default: str = "unassigned") -> str:
    """Safely extract a tag attribute (supporting common casing/aliases) from Azure Tags."""
    if raw_tags is None or pd.isna(raw_tags):
        return default

    parsed: Any = raw_tags
    if not isinstance(parsed, dict):
        text = str(raw_tags).strip()
        if not text:
            return default
        try:
            parsed = json.loads(text)
        except (ValueError, TypeError):
            return default

    if not isinstance(parsed, dict):
        return default

    lowered_map = {
        str(k).strip().lower(): v for k, v in parsed.items() if k is not None
    }
    candidate_keys = _AZURE_TAG_KEY_ALIASES.get(key.lower(), (key.lower(),))
    for candidate in candidate_keys:
        val = lowered_map.get(candidate)
        if val is not None and not pd.isna(val):
            cleaned = str(val).strip()
            if cleaned:
                return cleaned
    return default


def _build_aws_tags_json(env: Any, project: Any, cost_center: Any) -> str:
    """Serialize AWS user resourceTags columns into a canonical JSON tag object."""
    payload = {
        "env": str(env) if env is not None and not pd.isna(env) else "unassigned",
        "project": str(project) if project is not None and not pd.isna(project) else "unassigned",
        "cost_center": (
            str(cost_center)
            if cost_center is not None and not pd.isna(cost_center)
            else "unassigned"
        ),
    }
    return json.dumps(payload, separators=(",", ":"))


def normalize_aws_cur_df_to_focus(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize an AWS CUR Pandas DataFrame into strict FOCUS 1.0 schema columns."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected pandas DataFrame, got {type(df).__name__}.")
    if df.empty:
        return pd.DataFrame(columns=list(FOCUS_1_0_COLUMNS))

    usage_dt = pd.to_datetime(df["lineItem/UsageStartDate"], errors="raise", utc=True)
    period_dt = pd.to_datetime(df["bill/BillingPeriodStartDate"], errors="raise", utc=True)

    categories: list[str] = []
    subcategories: list[str] = []
    for svc, fam in zip(
        df["lineItem/ProductCode"].tolist(),
        df["product/ProductFamily"].tolist(),
    ):
        cat, sub = map_service_taxonomy("AWS", svc, fam)
        categories.append(cat)
        subcategories.append(sub)

    env_series = (
        df["resourceTags/user:Environment"]
        if "resourceTags/user:Environment" in df.columns
        else pd.Series(["unassigned"] * len(df), index=df.index)
    )
    proj_series = (
        df["resourceTags/user:Project"]
        if "resourceTags/user:Project" in df.columns
        else pd.Series(["unassigned"] * len(df), index=df.index)
    )
    cc_series = (
        df["resourceTags/user:CostCenter"]
        if "resourceTags/user:CostCenter" in df.columns
        else pd.Series(["unassigned"] * len(df), index=df.index)
    )
    payer_series = (
        df["bill/PayerAccountId"]
        if "bill/PayerAccountId" in df.columns
        else df["lineItem/UsageAccountId"]
    )
    blended_series = (
        df["lineItem/BlendedCost"]
        if "lineItem/BlendedCost" in df.columns
        else df["lineItem/UnblendedCost"]
    )

    tags_col = [
        _build_aws_tags_json(e, p, c)
        for e, p, c in zip(env_series.tolist(), proj_series.tolist(), cc_series.tolist())
    ]

    result = pd.DataFrame(
        {
            "ChargeId": df["identity/LineItemId"].astype(str),
            "ProviderName": "AWS",
            "PublisherName": PUBLISHER_BY_PROVIDER["AWS"],
            "BillingAccountId": df["lineItem/UsageAccountId"].astype(str),
            "BillingAccountName": payer_series.astype(str),
            "BillingPeriodStart": period_dt.dt.strftime("%Y-%m-%d"),
            "ChargePeriodStart": usage_dt.dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ChargeDate": usage_dt.dt.strftime("%Y-%m-%d"),
            "BillingMonth": usage_dt.dt.strftime("%Y-%m"),
            "ChargeCategory": df["lineItem/LineItemType"].map(
                lambda x: normalize_charge_category("AWS", x)
            ),
            "PricingCategory": df["lineItem/LineItemType"].map(
                lambda x: normalize_pricing_category("AWS", x)
            ),
            "ServiceCategory": categories,
            "ServiceSubcategory": subcategories,
            "ServiceName": df["lineItem/ProductCode"].astype(str),
            "ResourceId": df["lineItem/ResourceId"].astype(str),
            "ResourceName": df["lineItem/ResourceId"].astype(str),
            "RegionId": df["product/region"].astype(str),
            "RegionName": df["product/region"].map(normalize_region_name),
            "ConsumedQuantity": pd.to_numeric(df["lineItem/UsageAmount"], errors="raise").astype(
                "float64"
            ),
            "ConsumedUnit": df["pricing/unit"].map(normalize_consumed_unit),
            "BilledCost": pd.to_numeric(df["lineItem/UnblendedCost"], errors="raise").astype(
                "float64"
            ),
            "EffectiveCost": pd.to_numeric(blended_series, errors="raise").astype("float64"),
            "BillingCurrency": df["lineItem/CurrencyCode"].map(normalize_currency_code),
            "Environment": env_series.fillna("unassigned").astype(str),
            "ProjectId": proj_series.fillna("unassigned").astype(str),
            "Tags": tags_col,
        }
    )
    return result[list(FOCUS_1_0_COLUMNS)]


def normalize_azure_billing_df_to_focus(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize an Azure EA/MCA billing Pandas DataFrame into strict FOCUS 1.0 columns."""
    if not isinstance(df, pd.DataFrame):
        raise TypeError(f"Expected pandas DataFrame, got {type(df).__name__}.")
    if df.empty:
        return pd.DataFrame(columns=list(FOCUS_1_0_COLUMNS))

    usage_dt = pd.to_datetime(df["Date"], errors="raise")
    period_series = (
        pd.to_datetime(df["BillingPeriodStartDate"], errors="raise")
        if "BillingPeriodStartDate" in df.columns
        else usage_dt.dt.to_period("M").dt.to_timestamp()
    )

    categories: list[str] = []
    subcategories: list[str] = []
    for svc, subcat in zip(
        df["MeterCategory"].tolist(),
        df["MeterSubCategory"].tolist(),
    ):
        cat, sub = map_service_taxonomy("Azure", svc, subcat)
        categories.append(cat)
        subcategories.append(sub)

    pricing_series = (
        df["PricingModel"]
        if "PricingModel" in df.columns
        else pd.Series(["OnDemand"] * len(df), index=df.index)
    )
    sub_name_series = (
        df["SubscriptionName"]
        if "SubscriptionName" in df.columns
        else df["SubscriptionId"]
    )
    tags_series = (
        df["Tags"]
        if "Tags" in df.columns
        else pd.Series(['{"env":"unassigned","project":"unassigned"}'] * len(df), index=df.index)
    )

    result = pd.DataFrame(
        {
            "ChargeId": df["BillingRecordId"].astype(str),
            "ProviderName": "Azure",
            "PublisherName": PUBLISHER_BY_PROVIDER["Azure"],
            "BillingAccountId": df["SubscriptionId"].astype(str),
            "BillingAccountName": sub_name_series.astype(str),
            "BillingPeriodStart": period_series.dt.strftime("%Y-%m-%d"),
            "ChargePeriodStart": usage_dt.dt.strftime("%Y-%m-%dT00:00:00Z"),
            "ChargeDate": usage_dt.dt.strftime("%Y-%m-%d"),
            "BillingMonth": usage_dt.dt.strftime("%Y-%m"),
            "ChargeCategory": pricing_series.map(
                lambda x: normalize_charge_category("Azure", x)
            ),
            "PricingCategory": pricing_series.map(
                lambda x: normalize_pricing_category("Azure", x)
            ),
            "ServiceCategory": categories,
            "ServiceSubcategory": subcategories,
            "ServiceName": df["MeterCategory"].astype(str),
            "ResourceId": df["ResourceId"].astype(str),
            "ResourceName": df["ResourceId"].astype(str),
            "RegionId": df["ResourceLocation"].astype(str),
            "RegionName": df["ResourceLocation"].map(normalize_region_name),
            "ConsumedQuantity": pd.to_numeric(df["Quantity"], errors="raise").astype("float64"),
            "ConsumedUnit": df["UnitOfMeasure"].map(normalize_consumed_unit),
            "BilledCost": pd.to_numeric(df["CostInBillingCurrency"], errors="raise").astype(
                "float64"
            ),
            "EffectiveCost": pd.to_numeric(df["CostInBillingCurrency"], errors="raise").astype(
                "float64"
            ),
            "BillingCurrency": df["BillingCurrency"].map(normalize_currency_code),
            "Environment": tags_series.map(lambda raw: _extract_azure_tag(raw, "env")),
            "ProjectId": tags_series.map(lambda raw: _extract_azure_tag(raw, "project")),
            "Tags": tags_series.fillna("{}").astype(str),
        }
    )
    return result[list(FOCUS_1_0_COLUMNS)]


def _build_taxonomy_sql_case(provider: str, service_expr: str, *, index: int) -> str:
    """Build SQL CASE expression for ServiceCategory (index=0) or Subcategory (index=1)."""
    mapping = {
        raw_service: values[index]
        for (prov, raw_service), values in SERVICE_TAXONOMY.items()
        if prov == provider
    }
    default_expr = "'Other'" if index == 0 else f"CAST({service_expr} AS VARCHAR)"
    return build_sql_case_expression(service_expr, mapping, default_expr=default_expr)


def build_aws_focus_select_sql(source_table: str = "aws_cur_raw") -> str:
    """Generate the DuckDB SQL SELECT projecting aws_cur_raw into FOCUS 1.0 columns."""
    charge_cat_sql = build_sql_case_expression(
        '"lineItem/LineItemType"', AWS_CHARGE_CATEGORY_MAP, default_expr="'Usage'"
    )
    pricing_cat_sql = build_sql_case_expression(
        '"lineItem/LineItemType"', AWS_PRICING_CATEGORY_MAP, default_expr="'Standard'"
    )
    svc_cat_sql = _build_taxonomy_sql_case("AWS", '"lineItem/ProductCode"', index=0)
    svc_sub_sql = _build_taxonomy_sql_case("AWS", '"lineItem/ProductCode"', index=1)
    region_sql = build_sql_case_expression(
        '"product/region"',
        REGION_NAME_MAP,
        default_expr='CAST("product/region" AS VARCHAR)',
        case_insensitive=True,
    )
    unit_sql = build_sql_case_expression(
        '"pricing/unit"',
        UNIT_NORMALIZATION_MAP,
        default_expr='CAST("pricing/unit" AS VARCHAR)',
        case_insensitive=True,
    )

    return f"""
    SELECT
        CAST("identity/LineItemId" AS VARCHAR) AS ChargeId,
        'AWS' AS ProviderName,
        {sql_quote(PUBLISHER_BY_PROVIDER["AWS"])} AS PublisherName,
        CAST("lineItem/UsageAccountId" AS VARCHAR) AS BillingAccountId,
        CAST(COALESCE("bill/PayerAccountId", "lineItem/UsageAccountId") AS VARCHAR) AS BillingAccountName,
        CAST(STRFTIME(CAST("bill/BillingPeriodStartDate" AS TIMESTAMP), '%Y-%m-%d') AS DATE) AS BillingPeriodStart,
        CAST("lineItem/UsageStartDate" AS VARCHAR) AS ChargePeriodStart,
        CAST(usage_date AS DATE) AS ChargeDate,
        CAST(billing_month AS VARCHAR) AS BillingMonth,
        ({charge_cat_sql}) AS ChargeCategory,
        ({pricing_cat_sql}) AS PricingCategory,
        ({svc_cat_sql}) AS ServiceCategory,
        ({svc_sub_sql}) AS ServiceSubcategory,
        CAST("lineItem/ProductCode" AS VARCHAR) AS ServiceName,
        CAST("lineItem/ResourceId" AS VARCHAR) AS ResourceId,
        CAST("lineItem/ResourceId" AS VARCHAR) AS ResourceName,
        CAST("product/region" AS VARCHAR) AS RegionId,
        ({region_sql}) AS RegionName,
        CAST("lineItem/UsageAmount" AS DOUBLE) AS ConsumedQuantity,
        ({unit_sql}) AS ConsumedUnit,
        CAST("lineItem/UnblendedCost" AS DOUBLE) AS BilledCost,
        CAST(COALESCE("lineItem/BlendedCost", "lineItem/UnblendedCost") AS DOUBLE) AS EffectiveCost,
        COALESCE(NULLIF(UPPER(TRIM(CAST("lineItem/CurrencyCode" AS VARCHAR))), ''), 'USD') AS BillingCurrency,
        COALESCE(NULLIF(TRIM(CAST("resourceTags/user:Environment" AS VARCHAR)), ''), 'unassigned') AS Environment,
        COALESCE(NULLIF(TRIM(CAST("resourceTags/user:Project" AS VARCHAR)), ''), 'unassigned') AS ProjectId,
        json_object(
            'env', COALESCE("resourceTags/user:Environment", 'unassigned'),
            'project', COALESCE("resourceTags/user:Project", 'unassigned'),
            'cost_center', COALESCE("resourceTags/user:CostCenter", 'unassigned')
        )::VARCHAR AS Tags
    FROM {source_table}
    """


def _build_azure_tag_sql_expr(tag_paths: tuple[str, ...]) -> str:
    """Build a safe DuckDB SQL expression extracting tag aliases from JSON Tags."""
    extracts = ", ".join(
        f"NULLIF(TRIM(json_extract_string(\"Tags\", {sql_quote(path)})), '')"
        for path in tag_paths
    )
    return (
        'CASE WHEN "Tags" IS NOT NULL AND json_valid(CAST("Tags" AS VARCHAR)) '
        f"THEN COALESCE({extracts}, 'unassigned') ELSE 'unassigned' END"
    )


def build_azure_focus_select_sql(source_table: str = "azure_billing_raw") -> str:
    """Generate the DuckDB SQL SELECT projecting azure_billing_raw into FOCUS 1.0 columns."""
    pricing_cat_sql = build_sql_case_expression(
        '"PricingModel"', AZURE_PRICING_CATEGORY_MAP, default_expr="'Standard'"
    )
    svc_cat_sql = _build_taxonomy_sql_case("Azure", '"MeterCategory"', index=0)
    svc_sub_sql = _build_taxonomy_sql_case("Azure", '"MeterCategory"', index=1)
    region_sql = build_sql_case_expression(
        '"ResourceLocation"',
        REGION_NAME_MAP,
        default_expr='CAST("ResourceLocation" AS VARCHAR)',
        case_insensitive=True,
    )
    unit_sql = build_sql_case_expression(
        '"UnitOfMeasure"',
        UNIT_NORMALIZATION_MAP,
        default_expr='CAST("UnitOfMeasure" AS VARCHAR)',
        case_insensitive=True,
    )
    env_sql = _build_azure_tag_sql_expr(("$.env", "$.Environment", "$.environment"))
    proj_sql = _build_azure_tag_sql_expr(
        ("$.project", "$.Project", "$.project_id", "$.Application")
    )

    return f"""
    SELECT
        CAST("BillingRecordId" AS VARCHAR) AS ChargeId,
        'Azure' AS ProviderName,
        {sql_quote(PUBLISHER_BY_PROVIDER["Azure"])} AS PublisherName,
        CAST("SubscriptionId" AS VARCHAR) AS BillingAccountId,
        CAST(COALESCE("SubscriptionName", "SubscriptionId") AS VARCHAR) AS BillingAccountName,
        CAST("BillingPeriodStartDate" AS DATE) AS BillingPeriodStart,
        CAST(STRFTIME(CAST(usage_date AS TIMESTAMP), '%Y-%m-%dT00:00:00Z') AS VARCHAR) AS ChargePeriodStart,
        CAST(usage_date AS DATE) AS ChargeDate,
        CAST(billing_month AS VARCHAR) AS BillingMonth,
        'Usage' AS ChargeCategory,
        ({pricing_cat_sql}) AS PricingCategory,
        ({svc_cat_sql}) AS ServiceCategory,
        ({svc_sub_sql}) AS ServiceSubcategory,
        CAST("MeterCategory" AS VARCHAR) AS ServiceName,
        CAST("ResourceId" AS VARCHAR) AS ResourceId,
        CAST("ResourceId" AS VARCHAR) AS ResourceName,
        CAST("ResourceLocation" AS VARCHAR) AS RegionId,
        ({region_sql}) AS RegionName,
        CAST("Quantity" AS DOUBLE) AS ConsumedQuantity,
        ({unit_sql}) AS ConsumedUnit,
        CAST("CostInBillingCurrency" AS DOUBLE) AS BilledCost,
        CAST("CostInBillingCurrency" AS DOUBLE) AS EffectiveCost,
        COALESCE(NULLIF(UPPER(TRIM(CAST("BillingCurrency" AS VARCHAR))), ''), 'USD') AS BillingCurrency,
        ({env_sql}) AS Environment,
        ({proj_sql}) AS ProjectId,
        COALESCE(CAST("Tags" AS VARCHAR), '{{}}') AS Tags
    FROM {source_table}
    """


def normalize_duckdb_warehouse_to_focus(
    conn: duckdb.DuckDBPyConnection,
    *,
    target_table: str = "focus_cost_and_usage",
    aws_table: str = "aws_cur_raw",
    azure_table: str = "azure_billing_raw",
) -> FocusNormalizationReport:
    """Materialize unified FOCUS 1.0 cost & usage table inside DuckDB."""
    start = time.perf_counter()
    existing_tables = {
        row[0]
        for row in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main';"
        ).fetchall()
    }

    union_queries: list[str] = []
    if aws_table in existing_tables:
        union_queries.append(build_aws_focus_select_sql(aws_table))
    if azure_table in existing_tables:
        union_queries.append(build_azure_focus_select_sql(azure_table))

    if not union_queries:
        raise ValueError(
            f"Neither '{aws_table}' nor '{azure_table}' exists in DuckDB warehouse."
        )

    union_sql = "\nUNION ALL\n".join(union_queries)
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE {target_table} AS
        SELECT *
        FROM ({union_sql})
        ORDER BY BillingMonth, ProviderName, ChargeDate, ServiceCategory;
        """
    )

    conn.execute(
        f"""
        CREATE OR REPLACE VIEW focus_daily_account_service_vw AS
        SELECT
            ChargeDate AS charge_date,
            BillingMonth AS billing_month,
            ProviderName AS provider_name,
            BillingAccountId AS billing_account_id,
            BillingAccountName AS billing_account_name,
            ServiceCategory AS service_category,
            COUNT(*) AS line_item_count,
            COUNT(DISTINCT ResourceId) AS distinct_resources,
            ROUND(SUM(ConsumedQuantity), 4) AS total_consumed_quantity,
            ROUND(SUM(BilledCost), 4) AS total_billed_cost,
            ROUND(SUM(EffectiveCost), 4) AS total_effective_cost,
            ROUND(SUM(BilledCost - EffectiveCost), 4) AS commitment_discount_savings
        FROM {target_table}
        GROUP BY
            ChargeDate,
            BillingMonth,
            ProviderName,
            BillingAccountId,
            BillingAccountName,
            ServiceCategory;
        """
    )

    summary = conn.execute(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            COALESCE(SUM(CASE WHEN ProviderName = 'AWS' THEN 1 ELSE 0 END), 0) AS aws_rows,
            COALESCE(SUM(CASE WHEN ProviderName = 'Azure' THEN 1 ELSE 0 END), 0) AS azure_rows,
            COALESCE(ROUND(SUM(BilledCost), 4), 0.0) AS total_billed_cost,
            COALESCE(ROUND(SUM(EffectiveCost), 4), 0.0) AS total_effective_cost
        FROM {target_table};
        """
    ).fetchone()

    categories = [
        str(r[0])
        for r in conn.execute(
            f"SELECT DISTINCT ServiceCategory FROM {target_table} ORDER BY ServiceCategory;"
        ).fetchall()
    ]

    duration = time.perf_counter() - start
    return FocusNormalizationReport(
        table_name=target_table,
        total_rows=int(summary[0]),
        aws_rows=int(summary[1]),
        azure_rows=int(summary[2]),
        total_billed_cost=float(summary[3]),
        total_effective_cost=float(summary[4]),
        service_categories=categories,
        duration_seconds=duration,
    )
