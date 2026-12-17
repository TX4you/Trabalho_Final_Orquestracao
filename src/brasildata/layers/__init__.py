"""Camadas Medalhão (Bronze, Silver e Gold) do BrasilData."""

from brasildata.layers.bronze import (
    BronzeResult,
    BronzeRow,
    BronzeVersionRecord,
    compute_payload_hash,
    ingest_bronze,
    select_effective_bronze_versions,
)
from brasildata.layers.gold import (
    GoldLatestRow,
    GoldMonthlyRow,
    GoldResult,
    build_latest_indicators,
    build_monthly_indicators,
    classify_month_period_status,
    compound_daily_rates,
    is_consecutive_month,
    is_month_partial,
    process_gold,
    resolve_month_provenance,
)
from brasildata.layers.silver import (
    RejectedRecord,
    SilverCandidate,
    SilverResult,
    evaluate_series_quality,
    parse_bcb_date,
    parse_economic_decimal,
    process_silver,
    resolve_silver_candidates,
    validate_and_normalize_record,
)

__all__ = [
    "BronzeResult",
    "BronzeRow",
    "BronzeVersionRecord",
    "GoldLatestRow",
    "GoldMonthlyRow",
    "GoldResult",
    "RejectedRecord",
    "SilverCandidate",
    "SilverResult",
    "build_latest_indicators",
    "build_monthly_indicators",
    "compound_daily_rates",
    "compute_payload_hash",
    "ingest_bronze",
    "is_consecutive_month",
    "is_month_partial",
    "parse_bcb_date",
    "parse_economic_decimal",
    "process_gold",
    "process_silver",
    "resolve_silver_candidates",
    "select_effective_bronze_versions",
    "validate_and_normalize_record",
]

