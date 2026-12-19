"""Module 03 – FOCUS 1.0 Normalization & Cross-Cloud Parity Validation."""

from __future__ import annotations

from .focus_normalizer import (
    FocusNormalizationReport,
    build_aws_focus_select_sql,
    build_azure_focus_select_sql,
    normalize_aws_cur_df_to_focus,
    normalize_azure_billing_df_to_focus,
    normalize_duckdb_warehouse_to_focus,
)
from .focus_schema import (
    FOCUS_1_0_COLUMNS,
    FOCUS_1_0_REQUIRED_COLUMNS,
    FOCUS_CHARGE_CATEGORIES,
    FOCUS_PRICING_CATEGORIES,
    FOCUS_SERVICE_CATEGORIES,
    FOCUS_SPEC_VERSION,
    PUBLISHER_BY_PROVIDER,
    REGION_NAME_MAP,
    SERVICE_TAXONOMY,
    UNIT_NORMALIZATION_MAP,
    FocusValidationReport,
    map_service_taxonomy,
    normalize_charge_category,
    normalize_consumed_unit,
    normalize_currency_code,
    normalize_pricing_category,
    normalize_region_name,
    validate_focus_dataframe,
)
from .parity_validator import (
    CrossCloudParityReport,
    validate_cross_cloud_parity,
)

__all__ = [
    "FOCUS_SPEC_VERSION",
    "FOCUS_1_0_COLUMNS",
    "FOCUS_1_0_REQUIRED_COLUMNS",
    "FOCUS_CHARGE_CATEGORIES",
    "FOCUS_PRICING_CATEGORIES",
    "FOCUS_SERVICE_CATEGORIES",
    "PUBLISHER_BY_PROVIDER",
    "SERVICE_TAXONOMY",
    "UNIT_NORMALIZATION_MAP",
    "REGION_NAME_MAP",
    "FocusValidationReport",
    "FocusNormalizationReport",
    "CrossCloudParityReport",
    "map_service_taxonomy",
    "normalize_consumed_unit",
    "normalize_currency_code",
    "normalize_region_name",
    "normalize_charge_category",
    "normalize_pricing_category",
    "validate_focus_dataframe",
    "normalize_aws_cur_df_to_focus",
    "normalize_azure_billing_df_to_focus",
    "build_aws_focus_select_sql",
    "build_azure_focus_select_sql",
    "normalize_duckdb_warehouse_to_focus",
    "validate_cross_cloud_parity",
]
