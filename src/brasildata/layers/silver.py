"""Camada Silver: normalização, validação de domínio, deduplicação e UPSERT transacional."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

from brasildata.catalog import INDICATORS_CATALOG, REQUIRED_SGS_CODES, IndicatorSpec
from brasildata.control import PipelineRunContext
from brasildata.layers.bronze import (
    BronzeVersionRecord,
    select_effective_bronze_versions,
    version_precedence_key,
)

logger = logging.getLogger(__name__)

DECIMAL_SCALE = Decimal("0.000001")


@dataclass(frozen=True)
class SilverCandidate:
    """Registro validado e normalizado pronto para UPSERT em silver.indicators."""

    sgs_code: int
    reference_date: date
    indicator_name: str
    value: Decimal
    unit: str
    periodicity: str
    source_name: str
    execution_mode: str
    source_precedence: tuple[int, datetime, datetime, int]


@dataclass(frozen=True)
class RejectedRecord:
    """Registro rejeitado na validação de qualidade da camada Silver."""

    sgs_code: int
    raw_date: str
    raw_value: str
    reason: str


@dataclass
class SilverResult:
    """Métricas detalhadas de qualidade e persistência da camada Silver."""

    rows_accepted: int = 0
    rows_rejected: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0
    rejection_reasons: dict[str, int] = field(default_factory=dict)
    series_quality: dict[int, dict[str, Any]] = field(default_factory=dict)


def parse_bcb_date(raw_date: Any) -> date:
    """Converte estritamente data no formato DD/MM/AAAA para `datetime.date`."""
    if not isinstance(raw_date, str):
        raise ValueError(f"Data inválida (tipo {type(raw_date).__name__}): {raw_date!r}")
    cleaned = raw_date.strip()
    if not cleaned:
        raise ValueError("Data vazia.")
    try:
        return datetime.strptime(cleaned, "%d/%m/%Y").date()
    except ValueError as exc:
        raise ValueError(f"Data fora do formato DD/MM/AAAA: {raw_date!r}") from exc


def parse_economic_decimal(raw_value: Any) -> Decimal:
    """Converte valor econômico para Decimal sem jamais converter ausência em zero."""
    if raw_value is None or isinstance(raw_value, bool):
        raise ValueError("Valor nulo ou booleano inválido.")

    text_val = str(raw_value).strip()
    if not text_val:
        raise ValueError("Valor vazio.")

    # Normaliza separador decimal se necessário (ex.: "10,50" -> "10.50")
    if "," in text_val and "." not in text_val:
        text_val = text_val.replace(",", ".")

    try:
        dec = Decimal(text_val)
    except InvalidOperation as exc:
        raise ValueError(f"Valor não numérico: {raw_value!r}") from exc

    if not dec.is_finite():
        raise ValueError(f"Valor não finito (NaN/Inf): {raw_value!r}")

    return dec.quantize(DECIMAL_SCALE, rounding=ROUND_HALF_UP)


def validate_and_normalize_record(
    record: BronzeVersionRecord,
    *,
    reference_today: date,
) -> tuple[SilverCandidate | None, RejectedRecord | None]:
    """Valida domínio econômico e normaliza um registro da Bronze para a Silver."""
    spec: IndicatorSpec | None = INDICATORS_CATALOG.get(record.sgs_code)
    if spec is None:
        return None, RejectedRecord(
            sgs_code=record.sgs_code,
            raw_date=record.raw_date,
            raw_value=record.raw_value,
            reason="unknown_indicator",
        )

    try:
        ref_date = parse_bcb_date(record.raw_date)
    except ValueError:
        return None, RejectedRecord(
            sgs_code=record.sgs_code,
            raw_date=record.raw_date,
            raw_value=record.raw_value,
            reason="invalid_date",
        )

    if ref_date > reference_today:
        return None, RejectedRecord(
            sgs_code=record.sgs_code,
            raw_date=record.raw_date,
            raw_value=record.raw_value,
            reason="future_date",
        )

    try:
        value = parse_economic_decimal(record.raw_value)
    except ValueError:
        return None, RejectedRecord(
            sgs_code=record.sgs_code,
            raw_date=record.raw_date,
            raw_value=record.raw_value,
            reason="invalid_numeric_value",
        )

    if spec.strictly_positive and value <= Decimal("0"):
        return None, RejectedRecord(
            sgs_code=record.sgs_code,
            raw_date=record.raw_date,
            raw_value=record.raw_value,
            reason="non_positive_value",
        )

    if not spec.allow_negative and value < Decimal("0"):
        return None, RejectedRecord(
            sgs_code=record.sgs_code,
            raw_date=record.raw_date,
            raw_value=record.raw_value,
            reason="negative_value_not_allowed",
        )

    candidate = SilverCandidate(
        sgs_code=spec.sgs_code,
        reference_date=ref_date,
        indicator_name=spec.name,
        value=value,
        unit=spec.unit,
        periodicity=spec.periodicity,
        source_name=record.source_name,
        execution_mode=record.execution_mode.upper(),
        source_precedence=version_precedence_key(record),
    )
    return candidate, None


def resolve_silver_candidates(
    bronze_records: Sequence[BronzeVersionRecord],
    *,
    reference_today: date,
) -> tuple[list[SilverCandidate], list[RejectedRecord]]:
    """Seleciona versões vigentes da Bronze, valida e deduplica por (sgs_code, reference_date)."""
    effective_versions = select_effective_bronze_versions(bronze_records)
    deduped: dict[tuple[int, date], SilverCandidate] = {}
    rejected: list[RejectedRecord] = []

    for rec in effective_versions.values():
        candidate, rej = validate_and_normalize_record(rec, reference_today=reference_today)
        if rej is not None:
            rejected.append(rej)
            continue
        assert candidate is not None
        key = (candidate.sgs_code, candidate.reference_date)
        existing = deduped.get(key)
        if existing is None or candidate.source_precedence > existing.source_precedence:
            deduped[key] = candidate

    ordered = sorted(deduped.values(), key=lambda c: (c.sgs_code, c.reference_date))
    return ordered, rejected


def _fetch_effective_bronze_rows(engine: Engine) -> list[BronzeVersionRecord]:
    """Lê do PostgreSQL a versão vigente de cada (sgs_code, raw_date) com prioridade LIVE."""
    sql = text(
        """
        SELECT DISTINCT ON (sgs_code, raw_date)
            id,
            sgs_code,
            raw_date,
            raw_value,
            source_name,
            execution_mode,
            ingested_at,
            last_seen_at
        FROM bronze.raw_indicators
        ORDER BY
            sgs_code,
            raw_date,
            CASE WHEN execution_mode = 'LIVE' THEN 0 ELSE 1 END ASC,
            last_seen_at DESC,
            ingested_at DESC,
            id DESC
        """
    )

    with engine.connect() as conn:
        result = conn.execute(sql)
        return [
            BronzeVersionRecord(
                id=int(row.id),
                sgs_code=int(row.sgs_code),
                raw_date=str(row.raw_date),
                raw_value=str(row.raw_value),
                source_name=str(row.source_name),
                execution_mode=str(row.execution_mode),
                ingested_at=row.ingested_at,
                last_seen_at=row.last_seen_at,
            )
            for row in result
        ]


def evaluate_series_quality(
    candidates: Sequence[SilverCandidate],
    rejected: Sequence[RejectedRecord],
    *,
    required_codes: tuple[int, ...] = REQUIRED_SGS_CODES,
    require_non_empty: bool = False,
) -> dict[int, dict[str, Any]]:
    """Avalia qualidade individualmente para cada uma das séries obrigatórias (D11/D21).

    Diferencia:
    - OK: série possui ao menos um registro válido.
    - EMPTY_LEGITIMATE: ausência legítima de observações (sem registros rejeitados),
      aceita apenas em janelas curtas (`require_non_empty=False`).
    - ALL_REJECTED: série possuía registros brutos e 100% foram rejeitados (falha crítica).
    """
    accepted_by_code: dict[int, int] = {code: 0 for code in required_codes}
    rejected_by_code: dict[int, int] = {code: 0 for code in required_codes}

    for cand in candidates:
        if cand.sgs_code in accepted_by_code:
            accepted_by_code[cand.sgs_code] += 1
    for rej in rejected:
        if rej.sgs_code in rejected_by_code:
            rejected_by_code[rej.sgs_code] += 1

    quality_report: dict[int, dict[str, Any]] = {}
    all_rejected_series: list[int] = []
    empty_series: list[int] = []

    for code in required_codes:
        acc = accepted_by_code[code]
        rej_cnt = rejected_by_code[code]
        if acc > 0:
            status = "OK"
        elif rej_cnt > 0:
            status = "ALL_REJECTED"
            all_rejected_series.append(code)
        else:
            status = "EMPTY_LEGITIMATE"
            empty_series.append(code)
        quality_report[code] = {
            "status": status,
            "accepted": acc,
            "rejected": rej_cnt,
        }

    if all_rejected_series:
        raise ValueError(
            "Qualidade crítica por indicador (D11): 100% dos registros rejeitados "
            f"para a(s) série(s) obrigatória(s) SGS {all_rejected_series}."
        )

    if require_non_empty and empty_series:
        raise ValueError(
            "Cobertura insuficiente em janela histórica (D21): nenhum dado válido "
            f"disponível para a(s) série(s) obrigatória(s) SGS {empty_series}."
        )

    return quality_report


def process_silver(
    engine: Engine,
    *,
    run_ctx: PipelineRunContext,
    reference_today: date,
) -> SilverResult:
    """Executa saneamento e UPSERT transacional da camada Silver."""
    bronze_rows = _fetch_effective_bronze_rows(engine)
    candidates, rejected = resolve_silver_candidates(
        bronze_rows,
        reference_today=reference_today,
    )

    rejection_reasons: dict[str, int] = {}
    for rej in rejected:
        rejection_reasons[rej.reason] = rejection_reasons.get(rej.reason, 0) + 1
        logger.warning(
            "Silver rejeitou registro: sgs=%s data=%r valor=%r motivo=%s",
            rej.sgs_code,
            rej.raw_date,
            rej.raw_value,
            rej.reason,
        )

    if bronze_rows and not candidates:
        raise ValueError(
            "Qualidade de dados inviabilizou a camada Silver: "
            f"todos os {len(rejected)} registros da Bronze foram rejeitados ({rejection_reasons})."
        )

    window_days = (run_ctx.window_end - run_ctx.window_start).days
    series_quality = evaluate_series_quality(
        candidates,
        rejected,
        require_non_empty=window_days >= 60,
    )

    now_utc = datetime.now(timezone.utc)
    inserted = 0
    updated = 0
    unchanged = 0

    existing_sql = text(
        """
        SELECT sgs_code, reference_date, value, execution_mode, source_name
        FROM silver.indicators
        FOR UPDATE
        """
    )

    upsert_sql = text(
        """
        INSERT INTO silver.indicators (
            sgs_code, reference_date, indicator_name, value, unit, periodicity,
            source_name, execution_mode, last_run_id, created_at, updated_at
        )
        VALUES (
            :sgs_code, :reference_date, :indicator_name, :value, :unit, :periodicity,
            :source_name, :execution_mode, :last_run_id, :now_utc, :now_utc
        )
        ON CONFLICT (sgs_code, reference_date)
        DO UPDATE SET
            indicator_name = EXCLUDED.indicator_name,
            value = EXCLUDED.value,
            unit = EXCLUDED.unit,
            periodicity = EXCLUDED.periodicity,
            source_name = EXCLUDED.source_name,
            execution_mode = EXCLUDED.execution_mode,
            last_run_id = EXCLUDED.last_run_id,
            updated_at = EXCLUDED.updated_at
        WHERE NOT (
            silver.indicators.execution_mode = 'LIVE'
            AND EXCLUDED.execution_mode = 'OFFLINE'
        )
        """
    )

    with engine.begin() as conn:
        existing_map: dict[tuple[int, date], tuple[Decimal, str, str]] = {}
        for row in conn.execute(existing_sql):
            existing_map[(int(row.sgs_code), row.reference_date)] = (
                Decimal(row.value).quantize(DECIMAL_SCALE, rounding=ROUND_HALF_UP),
                str(row.execution_mode).upper(),
                str(row.source_name),
            )

        for cand in candidates:
            key = (cand.sgs_code, cand.reference_date)
            prev = existing_map.get(key)

            if prev is None:
                conn.execute(
                    upsert_sql,
                    {
                        "sgs_code": cand.sgs_code,
                        "reference_date": cand.reference_date,
                        "indicator_name": cand.indicator_name,
                        "value": cand.value,
                        "unit": cand.unit,
                        "periodicity": cand.periodicity,
                        "source_name": cand.source_name,
                        "execution_mode": cand.execution_mode,
                        "last_run_id": str(run_ctx.run_id),
                        "now_utc": now_utc,
                    },
                )
                inserted += 1
                continue

            prev_value, prev_mode, prev_source = prev
            # Proteção dupla: OFFLINE nunca sobrescreve LIVE
            if prev_mode == "LIVE" and cand.execution_mode == "OFFLINE":
                unchanged += 1
                continue

            if (
                prev_value == cand.value
                and prev_mode == cand.execution_mode
                and prev_source == cand.source_name
            ):
                unchanged += 1
                continue

            conn.execute(
                upsert_sql,
                {
                    "sgs_code": cand.sgs_code,
                    "reference_date": cand.reference_date,
                    "indicator_name": cand.indicator_name,
                    "value": cand.value,
                    "unit": cand.unit,
                    "periodicity": cand.periodicity,
                    "source_name": cand.source_name,
                    "execution_mode": cand.execution_mode,
                    "last_run_id": str(run_ctx.run_id),
                    "now_utc": now_utc,
                },
            )
            updated += 1

    logger.info(
        "Silver concluída: aceitos=%d, rejeitados=%d, inseridos=%d, atualizados=%d, inalterados=%d",
        len(candidates),
        len(rejected),
        inserted,
        updated,
        unchanged,
    )

    return SilverResult(
        rows_accepted=len(candidates),
        rows_rejected=len(rejected),
        rows_inserted=inserted,
        rows_updated=updated,
        rows_unchanged=unchanged,
        rejection_reasons=rejection_reasons,
        series_quality=series_quality,
    )

