"""Controle e auditoria de execuções na tabela control.pipeline_runs.

Nota operacional:
- Interrupções abruptas (ex.: SIGKILL, OOM ou queda de energia) podem deixar uma
  execução com status 'RUNNING' em control.pipeline_runs. Esta camada não garante
  encerramento automático nesses cenários extremos.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import Engine

from brasildata.config import VALID_EXECUTION_MODES

MAX_ERROR_MESSAGE_LEN = 2000


@dataclass
class RunMetrics:
    """Métricas consolidadas das camadas do pipeline para auditoria."""

    bronze_rows_read: int = 0
    bronze_rows_inserted: int = 0
    silver_rows_accepted: int = 0
    silver_rows_rejected: int = 0
    silver_rows_inserted: int = 0
    silver_rows_updated: int = 0
    silver_rows_unchanged: int = 0
    gold_monthly_rows_upserted: int = 0
    gold_latest_rows_upserted: int = 0
    source_metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PipelineRunContext:
    """Identidade e metadados imutáveis de uma execução em andamento."""

    run_id: UUID
    flow_name: str
    execution_mode: str
    window_start: date
    window_end: date
    started_at: datetime


def sanitize_error_message(error: BaseException | str) -> str:
    """Formata e trunca mensagens de erro com segurança para persistência."""
    raw = f"{type(error).__name__}: {error}" if isinstance(error, BaseException) else str(error)
    cleaned = " ".join(raw.split())
    if len(cleaned) > MAX_ERROR_MESSAGE_LEN:
        return cleaned[: MAX_ERROR_MESSAGE_LEN - 3] + "..."
    return cleaned


def start_pipeline_run(
    engine: Engine,
    *,
    flow_name: str,
    execution_mode: str,
    window_start: date,
    window_end: date,
    run_id: UUID | None = None,
    source_metadata: dict[str, Any] | None = None,
) -> PipelineRunContext:
    """Registra início de execução com status RUNNING em control.pipeline_runs.

    Aceita `run_id` externo para futura integração direta com `flow_run_id` do Prefect.
    """
    mode = execution_mode.upper().strip()
    if mode not in VALID_EXECUTION_MODES:
        raise ValueError(f"Modo de execução inválido: {execution_mode!r}")

    effective_run_id = run_id or uuid4()
    started_at = datetime.now(timezone.utc)

    sql = text(
        """
        INSERT INTO control.pipeline_runs (
            run_id, flow_name, execution_mode, status,
            started_at, window_start, window_end, source_metadata
        )
        VALUES (
            :run_id, :flow_name, :execution_mode, 'RUNNING',
            :started_at, :window_start, :window_end, CAST(:source_metadata AS JSONB)
        )
        """
    )

    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "run_id": str(effective_run_id),
                "flow_name": flow_name,
                "execution_mode": mode,
                "started_at": started_at,
                "window_start": window_start,
                "window_end": window_end,
                "source_metadata": json.dumps(source_metadata or {}, ensure_ascii=False),
            },
        )

    return PipelineRunContext(
        run_id=effective_run_id,
        flow_name=flow_name,
        execution_mode=mode,
        window_start=window_start,
        window_end=window_end,
        started_at=started_at,
    )


def complete_pipeline_run(
    engine: Engine,
    run_ctx: PipelineRunContext,
    metrics: RunMetrics,
) -> Decimal:
    """Finaliza execução com status SUCCESS, gravando métricas e duração."""
    finished_at = datetime.now(timezone.utc)
    duration = Decimal(str(round((finished_at - run_ctx.started_at).total_seconds(), 3)))

    sql = text(
        """
        UPDATE control.pipeline_runs
        SET
            status = 'SUCCESS',
            finished_at = :finished_at,
            duration_seconds = :duration_seconds,
            bronze_rows_read = :bronze_rows_read,
            bronze_rows_inserted = :bronze_rows_inserted,
            silver_rows_accepted = :silver_rows_accepted,
            silver_rows_rejected = :silver_rows_rejected,
            silver_rows_inserted = :silver_rows_inserted,
            silver_rows_updated = :silver_rows_updated,
            silver_rows_unchanged = :silver_rows_unchanged,
            gold_monthly_rows_upserted = :gold_monthly_rows_upserted,
            gold_latest_rows_upserted = :gold_latest_rows_upserted,
            source_metadata = CAST(:source_metadata AS JSONB),
            error_message = NULL
        WHERE run_id = :run_id
        """
    )

    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "run_id": str(run_ctx.run_id),
                "finished_at": finished_at,
                "duration_seconds": duration,
                "bronze_rows_read": metrics.bronze_rows_read,
                "bronze_rows_inserted": metrics.bronze_rows_inserted,
                "silver_rows_accepted": metrics.silver_rows_accepted,
                "silver_rows_rejected": metrics.silver_rows_rejected,
                "silver_rows_inserted": metrics.silver_rows_inserted,
                "silver_rows_updated": metrics.silver_rows_updated,
                "silver_rows_unchanged": metrics.silver_rows_unchanged,
                "gold_monthly_rows_upserted": metrics.gold_monthly_rows_upserted,
                "gold_latest_rows_upserted": metrics.gold_latest_rows_upserted,
                "source_metadata": json.dumps(metrics.source_metadata, ensure_ascii=False),
            },
        )

    return duration


def fail_pipeline_run(
    engine: Engine,
    run_ctx: PipelineRunContext,
    error: BaseException | str,
    metrics: RunMetrics | None = None,
) -> Decimal:
    """Registra encerramento com status FAILED, métricas parciais e erro sanitizado."""
    finished_at = datetime.now(timezone.utc)
    duration = Decimal(str(round((finished_at - run_ctx.started_at).total_seconds(), 3)))
    m = metrics or RunMetrics()

    sql = text(
        """
        UPDATE control.pipeline_runs
        SET
            status = 'FAILED',
            finished_at = :finished_at,
            duration_seconds = :duration_seconds,
            bronze_rows_read = :bronze_rows_read,
            bronze_rows_inserted = :bronze_rows_inserted,
            silver_rows_accepted = :silver_rows_accepted,
            silver_rows_rejected = :silver_rows_rejected,
            silver_rows_inserted = :silver_rows_inserted,
            silver_rows_updated = :silver_rows_updated,
            silver_rows_unchanged = :silver_rows_unchanged,
            gold_monthly_rows_upserted = :gold_monthly_rows_upserted,
            gold_latest_rows_upserted = :gold_latest_rows_upserted,
            source_metadata = CAST(:source_metadata AS JSONB),
            error_message = :error_message
        WHERE run_id = :run_id
        """
    )

    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "run_id": str(run_ctx.run_id),
                "finished_at": finished_at,
                "duration_seconds": duration,
                "bronze_rows_read": m.bronze_rows_read,
                "bronze_rows_inserted": m.bronze_rows_inserted,
                "silver_rows_accepted": m.silver_rows_accepted,
                "silver_rows_rejected": m.silver_rows_rejected,
                "silver_rows_inserted": m.silver_rows_inserted,
                "silver_rows_updated": m.silver_rows_updated,
                "silver_rows_unchanged": m.silver_rows_unchanged,
                "gold_monthly_rows_upserted": m.gold_monthly_rows_upserted,
                "gold_latest_rows_upserted": m.gold_latest_rows_upserted,
                "source_metadata": json.dumps(m.source_metadata, ensure_ascii=False),
                "error_message": sanitize_error_message(error),
            },
        )

    return duration


def has_successful_run(
    engine: Engine,
    execution_mode: str | None = None,
) -> bool:
    """Verifica se já existe execução SUCCESS (opcionalmente filtrada por modo LIVE/OFFLINE)."""
    if execution_mode is not None:
        mode = execution_mode.upper().strip()
        if mode not in VALID_EXECUTION_MODES:
            raise ValueError(f"Modo de execução inválido: {execution_mode!r}")
        sql = text(
            """
            SELECT EXISTS (
                SELECT 1
                FROM control.pipeline_runs
                WHERE status = 'SUCCESS'
                  AND execution_mode = :execution_mode
            )
            """
        )
        with engine.connect() as conn:
            return bool(conn.execute(sql, {"execution_mode": mode}).scalar())

    sql = text(
        """
        SELECT EXISTS (
            SELECT 1 FROM control.pipeline_runs WHERE status = 'SUCCESS'
        )
        """
    )
    with engine.connect() as conn:
        return bool(conn.execute(sql).scalar())

