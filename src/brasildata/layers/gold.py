"""Camada Gold: consolidação mensal semântica e último valor conhecido por indicador."""

from __future__ import annotations

import calendar
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Sequence
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.engine import Engine

from brasildata.catalog import INDICATORS_CATALOG, IndicatorSpec
from brasildata.clients.bcb_sgs import SOURCE_LIVE, SOURCE_OFFLINE
from brasildata.control import PipelineRunContext

logger = logging.getLogger(__name__)

SOURCE_MIXED = "BCB_SGS_MIXED"
MAX_INTERNAL_GAP_DAYS = 7
MAX_BOUNDARY_GAP_DAYS = 6
DECIMAL_SCALE = Decimal("0.000001")
HUNDRED = Decimal("100")
ONE = Decimal("1")


@dataclass(frozen=True)
class SilverObservation:
    """Observação normalizada lida da camada Silver para cálculos Gold."""

    sgs_code: int
    reference_date: date
    value: Decimal
    source_name: str
    execution_mode: str


@dataclass(frozen=True)
class GoldMonthlyRow:
    """Registro consolidado mensal para gold.monthly_indicators."""

    sgs_code: int
    reference_month: date
    indicator_name: str
    unit: str
    periodicity: str
    aggregation_method: str
    period_status: str
    is_partial_month: bool
    consolidated_value: Decimal
    avg_value: Decimal | None
    min_value: Decimal | None
    max_value: Decimal | None
    mom_variation_abs: Decimal | None
    mom_variation_pct: Decimal | None
    observations_count: int
    last_reference_date: date
    source_name: str
    execution_mode: str
    last_run_id: UUID


@dataclass(frozen=True)
class GoldLatestRow:
    """Último valor conhecido de um indicador para gold.latest_indicators."""

    sgs_code: int
    indicator_name: str
    reference_date: date
    latest_value: Decimal
    previous_reference_date: date | None
    previous_value: Decimal | None
    delta_abs: Decimal | None
    delta_pct: Decimal | None
    unit: str
    periodicity: str
    source_name: str
    execution_mode: str
    last_run_id: UUID


@dataclass
class GoldResult:
    """Métricas de persistência da camada Gold."""

    monthly_rows_upserted: int = 0
    latest_rows_upserted: int = 0


def _q(value: Decimal) -> Decimal:
    return value.quantize(DECIMAL_SCALE, rounding=ROUND_HALF_UP)


def is_consecutive_month(previous_month: date, current_month: date) -> bool:
    """Retorna True somente se `current_month` for o mês imediatamente seguinte."""
    prev_index = previous_month.year * 12 + previous_month.month
    curr_index = current_month.year * 12 + current_month.month
    return (curr_index - prev_index) == 1


def compound_daily_rates(daily_rates: Sequence[Decimal]) -> Decimal:
    """Compõe taxas diárias (% a.d.) em taxa mensal acumulada (%): (∏(1 + r/100) - 1) * 100."""
    if not daily_rates:
        raise ValueError("Lista de taxas diárias vazia para composição do CDI.")
    factor = ONE
    for rate in daily_rates:
        factor *= ONE + (rate / HUNDRED)
    return _q((factor - ONE) * HUNDRED)


def is_month_partial(
    spec: IndicatorSpec,
    reference_month: date,
    *,
    as_of_date: date,
    window_start: date | None = None,
) -> bool:
    """Determina se um mês consolidado representa período parcial ou completo.

    - Séries mensais oficiais (IPCA 433, IGP-M 189): uma vez publicadas pelo BCB,
      representam o resultado fechado do mês (`False`).
    - Séries diárias (Selic 432, Dólar 1, CDI 12): o mês corrente em andamento
      (`reference_month >= 1º dia do mês de as_of_date`) é `PARTIAL`; além disso,
      um primeiro mês truncado (`window_start.day > 1`) também é marcado como `PARTIAL`.
    """
    if spec.periodicity == "MENSAL":
        return False

    current_month_start = date(as_of_date.year, as_of_date.month, 1)
    if reference_month >= current_month_start:
        return True

    if window_start is not None:
        first_window_month = date(window_start.year, window_start.month, 1)
        if reference_month == first_window_month and window_start.day > 1:
            return True

    return False


def _count_weekdays_in_month(year: int, month: int) -> int:
    """Conta dias úteis nominais (seg-sex) de um mês via stdlib (sem calendário externo)."""
    _, num_days = calendar.monthrange(year, month)
    return sum(1 for day in range(1, num_days + 1) if date(year, month, day).weekday() < 5)


def classify_month_period_status(
    spec: IndicatorSpec,
    reference_month: date,
    observation_dates: Sequence[date],
    *,
    as_of_date: date,
    window_start: date | None = None,
) -> tuple[str, bool]:
    """Classifica cobertura do mês em COMPLETE, PARTIAL ou UNCONFIRMED (D16).

    Retorna `(period_status, is_partial_month)`:
    - Séries mensais oficiais (IPCA 433, IGP-M 189): publicação oficial -> `COMPLETE`.
    - Séries diárias:
      * Mês corrente em andamento ou primeiro mês truncado (`window_start.day > 1`): `PARTIAL`.
      * Mês encerrado com lacuna interna > 7 dias, lacuna de borda > 6 dias ou cobertura
        abaixo do piso esperado de dias úteis: `UNCONFIRMED` (não assumido como `COMPLETE`).
      * Caso contrário: `COMPLETE`.
    Limitação conhecida: sem calendário externo de feriados, ausências pontuais de 1-2 dias
    não são distinguíveis de feriados nacionais/locais.
    """
    if spec.periodicity == "MENSAL":
        return "COMPLETE", False

    current_month_start = date(as_of_date.year, as_of_date.month, 1)
    if reference_month >= current_month_start:
        return "PARTIAL", True

    if window_start is not None:
        first_window_month = date(window_start.year, window_start.month, 1)
        if reference_month == first_window_month and window_start.day > 1:
            return "PARTIAL", True

    if not observation_dates:
        return "UNCONFIRMED", True

    ordered_dates = sorted(set(observation_dates))
    _, last_day = calendar.monthrange(reference_month.year, reference_month.month)
    month_end = date(reference_month.year, reference_month.month, last_day)

    # Lacunas de borda (início ou fim do mês sem cobertura)
    if (ordered_dates[0] - reference_month).days > MAX_BOUNDARY_GAP_DAYS:
        return "UNCONFIRMED", True
    if (month_end - ordered_dates[-1]).days > MAX_BOUNDARY_GAP_DAYS:
        return "UNCONFIRMED", True

    # Lacuna interna relevante entre observações consecutivas
    for prev_d, curr_d in zip(ordered_dates, ordered_dates[1:]):
        if (curr_d - prev_d).days > MAX_INTERNAL_GAP_DAYS:
            return "UNCONFIRMED", True

    # Piso mínimo conservador de observações frente aos dias úteis nominais do mês
    expected_weekdays = _count_weekdays_in_month(reference_month.year, reference_month.month)
    min_expected_obs = max(15, expected_weekdays - 5)
    if len(ordered_dates) < min_expected_obs:
        return "UNCONFIRMED", True

    return "COMPLETE", False


def resolve_month_provenance(observations: Sequence[SilverObservation]) -> tuple[str, str]:
    """Determina proveniência efetiva do mês: LIVE, OFFLINE ou MIXED (D12)."""
    modes = {o.execution_mode.upper() for o in observations}
    if modes == {"LIVE", "OFFLINE"}:
        return SOURCE_MIXED, "MIXED"
    if modes == {"LIVE"}:
        return SOURCE_LIVE, "LIVE"
    return SOURCE_OFFLINE, "OFFLINE"


def build_monthly_indicators(
    observations: Sequence[SilverObservation],
    *,
    as_of_date: date,
    run_id: UUID,
    window_start: date | None = None,
) -> list[GoldMonthlyRow]:
    """Consolida observações Silver em métricas mensais respeitando a semântica de cada série."""
    grouped: dict[int, dict[date, list[SilverObservation]]] = defaultdict(lambda: defaultdict(list))
    for obs in observations:
        if obs.sgs_code not in INDICATORS_CATALOG:
            continue
        ref_month = date(obs.reference_date.year, obs.reference_date.month, 1)
        grouped[obs.sgs_code][ref_month].append(obs)

    monthly_rows: list[GoldMonthlyRow] = []

    for sgs_code in sorted(grouped.keys()):
        spec = INDICATORS_CATALOG[sgs_code]
        months_map = grouped[sgs_code]
        previous_row: GoldMonthlyRow | None = None

        for ref_month in sorted(months_map.keys()):
            month_obs = sorted(months_map[ref_month], key=lambda o: o.reference_date)
            values = [o.value for o in month_obs]
            obs_dates = [o.reference_date for o in month_obs]
            latest_obs = month_obs[-1]

            period_status, partial = classify_month_period_status(
                spec,
                ref_month,
                obs_dates,
                as_of_date=as_of_date,
                window_start=window_start,
            )
            month_source, month_mode = resolve_month_provenance(month_obs)

            if spec.aggregation_rule == "COMPOUNDED_MONTHLY":
                consolidated = compound_daily_rates(values)
                agg_method = "COMPOUNDED_MTD_PARTIAL" if partial else "COMPOUNDED_MONTHLY"
                unit = spec.partial_monthly_unit if partial else spec.monthly_unit
            elif spec.aggregation_rule == "END_OF_MONTH":
                consolidated = _q(latest_obs.value)
                agg_method = "END_OF_MONTH"
                unit = spec.monthly_unit
            elif spec.aggregation_rule == "MONTHLY_VALUE":
                consolidated = _q(latest_obs.value)
                agg_method = "MONTHLY_VALUE"
                unit = spec.monthly_unit
            else:
                raise ValueError(f"Regra de agregação desconhecida: {spec.aggregation_rule}")

            avg_val: Decimal | None = None
            min_val: Decimal | None = None
            max_val: Decimal | None = None
            if spec.compute_descriptive_stats:
                avg_val = _q(sum(values, Decimal("0")) / Decimal(len(values)))
                min_val = _q(min(values))
                max_val = _q(max(values))

            mom_abs: Decimal | None = None
            mom_pct: Decimal | None = None

            if previous_row is not None and is_consecutive_month(
                previous_row.reference_month, ref_month
            ):
                comparable = previous_row.unit == unit
                # Para CDI acumulado, só comparar meses com cobertura COMPLETE
                if spec.aggregation_rule == "COMPOUNDED_MONTHLY" and (
                    period_status != "COMPLETE" or previous_row.period_status != "COMPLETE"
                ):
                    comparable = False

                if comparable:
                    mom_abs = _q(consolidated - previous_row.consolidated_value)
                    if spec.allow_pct_variation and previous_row.consolidated_value > Decimal("0"):
                        mom_pct = _q(
                            (
                                (consolidated / previous_row.consolidated_value) - ONE
                            )
                            * HUNDRED
                        )

            row = GoldMonthlyRow(
                sgs_code=spec.sgs_code,
                reference_month=ref_month,
                indicator_name=spec.name,
                unit=unit,
                periodicity=spec.periodicity,
                aggregation_method=agg_method,
                period_status=period_status,
                is_partial_month=partial,
                consolidated_value=consolidated,
                avg_value=avg_val,
                min_value=min_val,
                max_value=max_val,
                mom_variation_abs=mom_abs,
                mom_variation_pct=mom_pct,
                observations_count=len(month_obs),
                last_reference_date=latest_obs.reference_date,
                source_name=month_source,
                execution_mode=month_mode,
                last_run_id=run_id,
            )
            monthly_rows.append(row)
            previous_row = row

    return monthly_rows


def build_latest_indicators(
    observations: Sequence[SilverObservation],
    *,
    run_id: UUID,
) -> list[GoldLatestRow]:
    """Constrói o último valor conhecido e a variação frente à observação anterior."""
    grouped: dict[int, list[SilverObservation]] = defaultdict(list)
    for obs in observations:
        if obs.sgs_code in INDICATORS_CATALOG:
            grouped[obs.sgs_code].append(obs)

    latest_rows: list[GoldLatestRow] = []

    for sgs_code in sorted(grouped.keys()):
        spec = INDICATORS_CATALOG[sgs_code]
        ordered = sorted(grouped[sgs_code], key=lambda o: o.reference_date)
        latest = ordered[-1]
        previous = ordered[-2] if len(ordered) >= 2 else None

        delta_abs: Decimal | None = None
        delta_pct: Decimal | None = None
        if previous is not None:
            delta_abs = _q(latest.value - previous.value)
            if spec.allow_pct_variation and previous.value > Decimal("0"):
                delta_pct = _q(((latest.value / previous.value) - ONE) * HUNDRED)

        latest_rows.append(
            GoldLatestRow(
                sgs_code=spec.sgs_code,
                indicator_name=spec.name,
                reference_date=latest.reference_date,
                latest_value=_q(latest.value),
                previous_reference_date=previous.reference_date if previous else None,
                previous_value=_q(previous.value) if previous else None,
                delta_abs=delta_abs,
                delta_pct=delta_pct,
                unit=spec.unit,
                periodicity=spec.periodicity,
                source_name=latest.source_name,
                execution_mode=latest.execution_mode,
                last_run_id=run_id,
            )
        )

    return latest_rows


def _fetch_silver_observations(engine: Engine) -> list[SilverObservation]:
    sql = text(
        """
        SELECT sgs_code, reference_date, value, source_name, execution_mode
        FROM silver.indicators
        ORDER BY sgs_code, reference_date ASC
        """
    )
    with engine.connect() as conn:
        return [
            SilverObservation(
                sgs_code=int(row.sgs_code),
                reference_date=row.reference_date,
                value=Decimal(row.value).quantize(DECIMAL_SCALE, rounding=ROUND_HALF_UP),
                source_name=str(row.source_name),
                execution_mode=str(row.execution_mode),
            )
            for row in conn.execute(sql)
        ]


def process_gold(
    engine: Engine,
    *,
    run_ctx: PipelineRunContext,
    as_of_date: date,
) -> GoldResult:
    """Recalcula deterministicamente e persiste gold.monthly_indicators e gold.latest_indicators."""
    observations = _fetch_silver_observations(engine)
    if not observations:
        raise ValueError("Camada Silver vazia: impossível consolidar camada Gold.")

    monthly_rows = build_monthly_indicators(
        observations,
        as_of_date=as_of_date,
        run_id=run_ctx.run_id,
        window_start=run_ctx.window_start,
    )
    latest_rows = build_latest_indicators(
        observations,
        run_id=run_ctx.run_id,
    )

    now_utc = datetime.now(timezone.utc)

    monthly_upsert_sql = text(
        """
        INSERT INTO gold.monthly_indicators (
            sgs_code, reference_month, indicator_name, unit, periodicity,
            aggregation_method, period_status, is_partial_month,
            consolidated_value, avg_value, min_value, max_value,
            mom_variation_abs, mom_variation_pct,
            observations_count, last_reference_date,
            source_name, execution_mode, last_run_id, updated_at
        )
        VALUES (
            :sgs_code, :reference_month, :indicator_name, :unit, :periodicity,
            :aggregation_method, :period_status, :is_partial_month,
            :consolidated_value, :avg_value, :min_value, :max_value,
            :mom_variation_abs, :mom_variation_pct,
            :observations_count, :last_reference_date,
            :source_name, :execution_mode, :last_run_id, :updated_at
        )
        ON CONFLICT (sgs_code, reference_month)
        DO UPDATE SET
            indicator_name = EXCLUDED.indicator_name,
            unit = EXCLUDED.unit,
            periodicity = EXCLUDED.periodicity,
            aggregation_method = EXCLUDED.aggregation_method,
            period_status = EXCLUDED.period_status,
            is_partial_month = EXCLUDED.is_partial_month,
            consolidated_value = EXCLUDED.consolidated_value,
            avg_value = EXCLUDED.avg_value,
            min_value = EXCLUDED.min_value,
            max_value = EXCLUDED.max_value,
            mom_variation_abs = EXCLUDED.mom_variation_abs,
            mom_variation_pct = EXCLUDED.mom_variation_pct,
            observations_count = EXCLUDED.observations_count,
            last_reference_date = EXCLUDED.last_reference_date,
            source_name = EXCLUDED.source_name,
            execution_mode = EXCLUDED.execution_mode,
            last_run_id = EXCLUDED.last_run_id,
            updated_at = EXCLUDED.updated_at
        """
    )

    latest_upsert_sql = text(
        """
        INSERT INTO gold.latest_indicators (
            sgs_code, indicator_name, reference_date, latest_value,
            previous_reference_date, previous_value, delta_abs, delta_pct,
            unit, periodicity, source_name, execution_mode, last_run_id, updated_at
        )
        VALUES (
            :sgs_code, :indicator_name, :reference_date, :latest_value,
            :previous_reference_date, :previous_value, :delta_abs, :delta_pct,
            :unit, :periodicity, :source_name, :execution_mode, :last_run_id, :updated_at
        )
        ON CONFLICT (sgs_code)
        DO UPDATE SET
            indicator_name = EXCLUDED.indicator_name,
            reference_date = EXCLUDED.reference_date,
            latest_value = EXCLUDED.latest_value,
            previous_reference_date = EXCLUDED.previous_reference_date,
            previous_value = EXCLUDED.previous_value,
            delta_abs = EXCLUDED.delta_abs,
            delta_pct = EXCLUDED.delta_pct,
            unit = EXCLUDED.unit,
            periodicity = EXCLUDED.periodicity,
            source_name = EXCLUDED.source_name,
            execution_mode = EXCLUDED.execution_mode,
            last_run_id = EXCLUDED.last_run_id,
            updated_at = EXCLUDED.updated_at
        """
    )

    with engine.begin() as conn:
        for row in monthly_rows:
            conn.execute(
                monthly_upsert_sql,
                {
                    "sgs_code": row.sgs_code,
                    "reference_month": row.reference_month,
                    "indicator_name": row.indicator_name,
                    "unit": row.unit,
                    "periodicity": row.periodicity,
                    "aggregation_method": row.aggregation_method,
                    "period_status": row.period_status,
                    "is_partial_month": row.is_partial_month,
                    "consolidated_value": row.consolidated_value,
                    "avg_value": row.avg_value,
                    "min_value": row.min_value,
                    "max_value": row.max_value,
                    "mom_variation_abs": row.mom_variation_abs,
                    "mom_variation_pct": row.mom_variation_pct,
                    "observations_count": row.observations_count,
                    "last_reference_date": row.last_reference_date,
                    "source_name": row.source_name,
                    "execution_mode": row.execution_mode,
                    "last_run_id": str(row.last_run_id),
                    "updated_at": now_utc,
                },
            )

        for row in latest_rows:
            conn.execute(
                latest_upsert_sql,
                {
                    "sgs_code": row.sgs_code,
                    "indicator_name": row.indicator_name,
                    "reference_date": row.reference_date,
                    "latest_value": row.latest_value,
                    "previous_reference_date": row.previous_reference_date,
                    "previous_value": row.previous_value,
                    "delta_abs": row.delta_abs,
                    "delta_pct": row.delta_pct,
                    "unit": row.unit,
                    "periodicity": row.periodicity,
                    "source_name": row.source_name,
                    "execution_mode": row.execution_mode,
                    "last_run_id": str(row.last_run_id),
                    "updated_at": now_utc,
                },
            )

    logger.info(
        "Gold concluída: monthly_upserted=%d, latest_upserted=%d",
        len(monthly_rows),
        len(latest_rows),
    )

    return GoldResult(
        monthly_rows_upserted=len(monthly_rows),
        latest_rows_upserted=len(latest_rows),
    )

