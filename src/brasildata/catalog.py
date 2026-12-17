"""Catálogo oficial dos indicadores econômicos SGS do Banco Central."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

Periodicity = Literal["DIARIA", "MENSAL"]
AggregationRule = Literal["END_OF_MONTH", "MONTHLY_VALUE", "COMPOUNDED_MONTHLY"]


@dataclass(frozen=True)
class IndicatorSpec:
    """Metadados e regras de validação/agregação de uma série SGS."""

    sgs_code: int
    name: str
    unit: str
    periodicity: Periodicity
    aggregation_rule: AggregationRule
    monthly_unit: str
    partial_monthly_unit: str
    allow_negative: bool
    strictly_positive: bool
    allow_pct_variation: bool
    compute_descriptive_stats: bool


INDICATORS_CATALOG: dict[int, IndicatorSpec] = {
    432: IndicatorSpec(
        sgs_code=432,
        name="Meta Selic",
        unit="% a.a.",
        periodicity="DIARIA",
        aggregation_rule="END_OF_MONTH",
        monthly_unit="% a.a.",
        partial_monthly_unit="% a.a.",
        allow_negative=False,
        strictly_positive=False,
        allow_pct_variation=False,
        compute_descriptive_stats=True,
    ),
    433: IndicatorSpec(
        sgs_code=433,
        name="IPCA mensal",
        unit="% a.m.",
        periodicity="MENSAL",
        aggregation_rule="MONTHLY_VALUE",
        monthly_unit="% a.m.",
        partial_monthly_unit="% a.m.",
        allow_negative=True,
        strictly_positive=False,
        allow_pct_variation=False,
        compute_descriptive_stats=False,
    ),
    1: IndicatorSpec(
        sgs_code=1,
        name="Dólar PTAX venda",
        unit="R$/USD",
        periodicity="DIARIA",
        aggregation_rule="END_OF_MONTH",
        monthly_unit="R$/USD",
        partial_monthly_unit="R$/USD",
        allow_negative=False,
        strictly_positive=True,
        allow_pct_variation=True,
        compute_descriptive_stats=True,
    ),
    12: IndicatorSpec(
        sgs_code=12,
        name="CDI diário",
        unit="% a.d.",
        periodicity="DIARIA",
        aggregation_rule="COMPOUNDED_MONTHLY",
        monthly_unit="% no mês (composto)",
        partial_monthly_unit="% no mês (parcial)",
        allow_negative=False,
        strictly_positive=False,
        allow_pct_variation=False,
        compute_descriptive_stats=True,
    ),
    189: IndicatorSpec(
        sgs_code=189,
        name="IGP-M mensal",
        unit="% a.m.",
        periodicity="MENSAL",
        aggregation_rule="MONTHLY_VALUE",
        monthly_unit="% a.m.",
        partial_monthly_unit="% a.m.",
        allow_negative=True,
        strictly_positive=False,
        allow_pct_variation=False,
        compute_descriptive_stats=False,
    ),
}

REQUIRED_SGS_CODES: tuple[int, ...] = (432, 433, 1, 12, 189)


def get_indicator(sgs_code: int) -> IndicatorSpec:
    """Retorna a especificação de um indicador conhecido ou lança KeyError."""
    if sgs_code not in INDICATORS_CATALOG:
        raise KeyError(f"Código SGS desconhecido no catálogo: {sgs_code}")
    return INDICATORS_CATALOG[sgs_code]


def list_indicators() -> tuple[IndicatorSpec, ...]:
    """Retorna todos os indicadores obrigatórios na ordem canônica."""
    return tuple(INDICATORS_CATALOG[code] for code in REQUIRED_SGS_CODES)

