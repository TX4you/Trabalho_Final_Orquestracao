"""Camada Bronze: ingestão bruta idempotente com rastreamento de revisões A -> B -> A."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Sequence
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.engine import Engine

from brasildata.catalog import REQUIRED_SGS_CODES
from brasildata.clients.bcb_sgs import (
    SOURCE_LIVE,
    SOURCE_OFFLINE,
    BcbSgsClient,
    load_offline_sample,
)
from brasildata.config import Settings
from brasildata.control import PipelineRunContext

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BronzeRow:
    """Registro bruto preparado para persistência na tabela bronze.raw_indicators."""

    sgs_code: int
    raw_date: str
    raw_value: str
    raw_payload: dict[str, Any]
    payload_hash: str
    source_name: str
    execution_mode: str
    run_id: UUID
    observed_at: datetime


@dataclass(frozen=True)
class BronzeVersionRecord:
    """Representação de uma versão persistida na Bronze para seleção da versão vigente."""

    id: int
    sgs_code: int
    raw_date: str
    raw_value: str
    source_name: str
    execution_mode: str
    ingested_at: datetime
    last_seen_at: datetime


@dataclass
class BronzeResult:
    """Resumo quantitativo da execução da camada Bronze."""

    rows_read: int = 0
    rows_inserted: int = 0
    rows_existing: int = 0
    series_counts: dict[int, int] = field(default_factory=dict)
    source_metadata: dict[str, Any] = field(default_factory=dict)


def compute_payload_hash(sgs_code: int, raw_date: str, raw_value: str) -> str:
    """Calcula SHA-256 canônico do registro bruto para idempotência e detecção de revisões."""
    canonical = f"{sgs_code}|{raw_date.strip()}|{raw_value.strip()}"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_bronze_rows(
    *,
    sgs_code: int,
    raw_records: Sequence[dict[str, Any]],
    source_name: str,
    execution_mode: str,
    run_id: UUID,
    observed_at: datetime | None = None,
) -> list[BronzeRow]:
    """Constrói e deduplica registros Bronze preservando o payload original."""
    ts = observed_at or datetime.now(timezone.utc)
    seen_keys: set[tuple[int, str, str, str]] = set()
    rows: list[BronzeRow] = []

    for item in raw_records:
        raw_date = "" if item.get("data") is None else str(item.get("data")).strip()
        raw_value = "" if item.get("valor") is None else str(item.get("valor")).strip()
        payload_hash = compute_payload_hash(sgs_code, raw_date, raw_value)
        dedup_key = (sgs_code, raw_date, payload_hash, execution_mode)
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        rows.append(
            BronzeRow(
                sgs_code=sgs_code,
                raw_date=raw_date,
                raw_value=raw_value,
                raw_payload=dict(item),
                payload_hash=payload_hash,
                source_name=source_name,
                execution_mode=execution_mode,
                run_id=run_id,
                observed_at=ts,
            )
        )

    return rows


def version_precedence_key(record: BronzeVersionRecord) -> tuple[int, datetime, datetime, int]:
    """Chave determinística de precedência entre versões da Bronze.

    Regras (em ordem de prioridade):
    1. LIVE sempre prevalece sobre OFFLINE (1 > 0).
    2. `last_seen_at` mais recente vence, tratando corretamente revisões A -> B -> A.
    3. Desempate por `ingested_at` e `id`.
    """
    authority = 1 if record.execution_mode.upper() == "LIVE" else 0
    return (authority, record.last_seen_at, record.ingested_at, record.id)


def select_effective_bronze_versions(
    records: Sequence[BronzeVersionRecord],
) -> dict[tuple[int, str], BronzeVersionRecord]:
    """Seleciona a versão vigente por (sgs_code, raw_date) com prioridade LIVE e suporte A->B->A."""
    winners: dict[tuple[int, str], BronzeVersionRecord] = {}
    for rec in records:
        key = (rec.sgs_code, rec.raw_date.strip())
        current = winners.get(key)
        if current is None or version_precedence_key(rec) > version_precedence_key(current):
            winners[key] = rec
    return winners


def persist_bronze_rows(engine: Engine, rows: Sequence[BronzeRow]) -> tuple[int, int]:
    """Persiste registros na bronze.raw_indicators com UPSERT de `last_seen_at` (sem duplicidade).

    Retorna `(rows_inserted, rows_existing)`.
    """
    if not rows:
        return 0, 0

    sql = text(
        """
        INSERT INTO bronze.raw_indicators (
            sgs_code, raw_date, raw_value, raw_payload, payload_hash,
            source_name, execution_mode, run_id,
            ingested_at, last_seen_at, last_seen_run_id, seen_count
        )
        VALUES (
            :sgs_code, :raw_date, :raw_value, CAST(:raw_payload AS JSONB), :payload_hash,
            :source_name, :execution_mode, :run_id,
            :observed_at, :observed_at, :run_id, 1
        )
        ON CONFLICT (sgs_code, raw_date, payload_hash, execution_mode)
        DO UPDATE SET
            last_seen_at = EXCLUDED.last_seen_at,
            last_seen_run_id = EXCLUDED.last_seen_run_id,
            seen_count = CASE
                WHEN bronze.raw_indicators.last_seen_run_id IS DISTINCT FROM EXCLUDED.last_seen_run_id
                THEN bronze.raw_indicators.seen_count + 1
                ELSE bronze.raw_indicators.seen_count
            END
        RETURNING (xmax = 0) AS inserted
        """
    )

    inserted = 0
    existing = 0

    with engine.begin() as conn:
        for row in rows:
            res = conn.execute(
                sql,
                {
                    "sgs_code": row.sgs_code,
                    "raw_date": row.raw_date,
                    "raw_value": row.raw_value,
                    "raw_payload": json.dumps(row.raw_payload, ensure_ascii=False),
                    "payload_hash": row.payload_hash,
                    "source_name": row.source_name,
                    "execution_mode": row.execution_mode,
                    "run_id": str(row.run_id),
                    "observed_at": row.observed_at,
                },
            )
            was_inserted = bool(res.scalar_one())
            if was_inserted:
                inserted += 1
            else:
                existing += 1

    return inserted, existing


def ingest_bronze(
    engine: Engine,
    *,
    run_ctx: PipelineRunContext,
    settings: Settings,
    client: BcbSgsClient | None = None,
    sgs_codes: tuple[int, ...] = REQUIRED_SGS_CODES,
) -> BronzeResult:
    """Executa ingestão Bronze no modo explícito LIVE ou OFFLINE (sem fallback silencioso)."""
    observed_at = datetime.now(timezone.utc)
    all_rows: list[BronzeRow] = []
    series_counts: dict[int, int] = {}
    source_metadata: dict[str, Any] = {"execution_mode": run_ctx.execution_mode}

    if run_ctx.execution_mode == "LIVE":
        active_client = client or BcbSgsClient.from_settings(settings)
        fetched = active_client.fetch_all_series(
            window_start=run_ctx.window_start,
            window_end=run_ctx.window_end,
            sgs_codes=sgs_codes,
        )
        source_metadata["source"] = SOURCE_LIVE
        for code in sgs_codes:
            series_res = fetched[code]
            series_counts[code] = len(series_res.records)
            all_rows.extend(
                build_bronze_rows(
                    sgs_code=code,
                    raw_records=series_res.records,
                    source_name=SOURCE_LIVE,
                    execution_mode="LIVE",
                    run_id=run_ctx.run_id,
                    observed_at=observed_at,
                )
            )
    elif run_ctx.execution_mode == "OFFLINE":
        bundle = load_offline_sample(
            sample_path=settings.offline_sample_path,
            manifest_path=settings.offline_manifest_path,
            required_codes=sgs_codes,
        )
        source_metadata["source"] = SOURCE_OFFLINE
        source_metadata["offline_manifest"] = {
            "collected_at": bundle.manifest["collected_at"],
            "window_start": bundle.manifest["window_start"],
            "window_end": bundle.manifest["window_end"],
            "sample_sha256": bundle.manifest["sample_sha256"],
        }
        for code in sgs_codes:
            records = bundle.series_data[code]
            series_counts[code] = len(records)
            all_rows.extend(
                build_bronze_rows(
                    sgs_code=code,
                    raw_records=records,
                    source_name=SOURCE_OFFLINE,
                    execution_mode="OFFLINE",
                    run_id=run_ctx.run_id,
                    observed_at=observed_at,
                )
            )
    else:
        raise ValueError(f"Modo de execução não suportado: {run_ctx.execution_mode!r}")

    source_metadata["series_counts"] = {str(k): v for k, v in series_counts.items()}
    rows_read = sum(series_counts.values())
    rows_inserted, rows_existing = persist_bronze_rows(engine, all_rows)

    logger.info(
        "Bronze concluída (%s): lidos=%d, inseridos=%d, já_existentes=%d",
        run_ctx.execution_mode,
        rows_read,
        rows_inserted,
        rows_existing,
    )

    return BronzeResult(
        rows_read=rows_read,
        rows_inserted=rows_inserted,
        rows_existing=rows_existing,
        series_counts=series_counts,
        source_metadata=source_metadata,
    )

