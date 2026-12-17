"""Orquestração Prefect 3.2.15 do pipeline Medalhão BrasilData.

Arquitetura de execução:
- Flow `brasildata-medallion` com 5 tasks independentes e dependências explícitas.
- `cache_policy=NO_CACHE` em todas as tasks de persistência.
- Task Bronze com `retries=0` (retry HTTP centralizado em nível único no `BcbSgsClient`
  com logger do Prefect injetado para observabilidade completa).
- Deployment `brasildata-daily` registrado automaticamente via `flow.serve()` com
  `CronSchedule(cron, timezone="America/Sao_Paulo")` e `limit=1`.
- Execução inicial condicional (`RUN_ON_STARTUP=true`) registrada no Prefect antes do
  loop de `flow.serve()`, evitando disparos redundantes em reinicializações.
"""

from __future__ import annotations

import logging
import os
from datetime import date
from pathlib import Path
from typing import Any
from uuid import UUID

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.client.schemas.schedules import CronSchedule
from prefect.runtime import flow_run

from brasildata.clients.bcb_sgs import BcbSgsClient
from brasildata.config import (
    VALID_EXECUTION_MODES,
    Settings,
    compute_history_window,
    load_settings,
)
from brasildata.control import (
    PipelineRunContext,
    RunMetrics,
    complete_pipeline_run,
    fail_pipeline_run,
    has_successful_run,
    start_pipeline_run,
)
from brasildata.db import create_db_engine, init_database_schema
from brasildata.layers.bronze import BronzeResult, ingest_bronze
from brasildata.layers.gold import GoldResult, process_gold
from brasildata.layers.silver import SilverResult, process_silver

FLOW_NAME = "brasildata-medallion"
DEPLOYMENT_NAME = "brasildata-daily"
RUNNER_READY_FILE = Path("/tmp/brasildata_runner.ready")

module_logger = logging.getLogger(__name__)


def _resolve_prefect_run_id() -> UUID | None:
    """Obtém o flow_run_id do Prefect quando disponível para correlacionar auditoria."""
    raw_id = getattr(flow_run, "id", None)
    if not raw_id:
        return None
    try:
        return UUID(str(raw_id))
    except ValueError:
        return None


@task(name="start-pipeline-run", retries=0, cache_policy=NO_CACHE)
def start_run_task(
    *,
    settings: Settings,
    execution_mode: str,
    window_start: date,
    window_end: date,
    prefect_run_id: UUID | None,
) -> PipelineRunContext:
    """Task 1: inicializa o registro de controle em control.pipeline_runs."""
    logger = get_run_logger()
    engine = create_db_engine(settings)
    try:
        init_database_schema(engine)
        run_ctx = start_pipeline_run(
            engine,
            flow_name=FLOW_NAME,
            execution_mode=execution_mode,
            window_start=window_start,
            window_end=window_end,
            run_id=prefect_run_id,
            source_metadata={
                "prefect_flow_run_id": str(prefect_run_id) if prefect_run_id else None,
            },
        )
        logger.info(
            "Execução iniciada: run_id=%s mode=%s janela=%s..%s",
            run_ctx.run_id,
            run_ctx.execution_mode,
            run_ctx.window_start,
            run_ctx.window_end,
        )
        return run_ctx
    finally:
        engine.dispose()


@task(name="ingest-bronze", retries=0, cache_policy=NO_CACHE)
def ingest_bronze_task(
    *,
    settings: Settings,
    run_ctx: PipelineRunContext,
) -> BronzeResult:
    """Task 2: ingestão Bronze com retries HTTP exclusivamente no cliente (sem duplicar)."""
    logger = get_run_logger()
    engine = create_db_engine(settings)
    try:
        client = BcbSgsClient.from_settings(settings, log=logger)
        result = ingest_bronze(
            engine,
            run_ctx=run_ctx,
            settings=settings,
            client=client,
        )
        logger.info(
            "Bronze finalizada: lidos=%d inseridos=%d existentes=%d series=%s",
            result.rows_read,
            result.rows_inserted,
            result.rows_existing,
            result.series_counts,
        )
        return result
    finally:
        engine.dispose()


@task(name="process-silver", retries=0, cache_policy=NO_CACHE)
def process_silver_task(
    *,
    settings: Settings,
    run_ctx: PipelineRunContext,
    bronze_result: BronzeResult,
    reference_today: date,
) -> SilverResult:
    """Task 3: saneamento, validação por indicador (D11) e UPSERT transacional na Silver."""
    logger = get_run_logger()
    logger.info(
        "Iniciando Silver após Bronze (lidos=%d, inseridos=%d).",
        bronze_result.rows_read,
        bronze_result.rows_inserted,
    )
    engine = create_db_engine(settings)
    try:
        result = process_silver(
            engine,
            run_ctx=run_ctx,
            reference_today=reference_today,
        )
        logger.info(
            "Silver finalizada: aceitos=%d rejeitados=%d inseridos=%d atualizados=%d inalterados=%d",
            result.rows_accepted,
            result.rows_rejected,
            result.rows_inserted,
            result.rows_updated,
            result.rows_unchanged,
        )
        return result
    finally:
        engine.dispose()


@task(name="consolidate-gold", retries=0, cache_policy=NO_CACHE)
def consolidate_gold_task(
    *,
    settings: Settings,
    run_ctx: PipelineRunContext,
    silver_result: SilverResult,
    as_of_date: date,
) -> GoldResult:
    """Task 4: consolidação mensal semântica (D12/D16) e latest_indicators na Gold."""
    logger = get_run_logger()
    logger.info(
        "Iniciando Gold após Silver (aceitos=%d, rejeitados=%d).",
        silver_result.rows_accepted,
        silver_result.rows_rejected,
    )
    engine = create_db_engine(settings)
    try:
        result = process_gold(
            engine,
            run_ctx=run_ctx,
            as_of_date=as_of_date,
        )
        logger.info(
            "Gold finalizada: monthly_upserted=%d latest_upserted=%d",
            result.monthly_rows_upserted,
            result.latest_rows_upserted,
        )
        return result
    finally:
        engine.dispose()


@task(name="finish-pipeline-run", retries=0, cache_policy=NO_CACHE)
def finish_run_task(
    *,
    settings: Settings,
    run_ctx: PipelineRunContext,
    metrics: RunMetrics,
) -> dict[str, Any]:
    """Task 5: finaliza auditoria com status SUCCESS e duração total."""
    logger = get_run_logger()
    engine = create_db_engine(settings)
    try:
        duration = complete_pipeline_run(engine, run_ctx, metrics)
        logger.info(
            "Execução concluída com SUCCESS: run_id=%s duracao=%ss",
            run_ctx.run_id,
            duration,
        )
        return {
            "run_id": str(run_ctx.run_id),
            "execution_mode": run_ctx.execution_mode,
            "status": "SUCCESS",
            "duration_seconds": float(duration),
            "bronze_rows_read": metrics.bronze_rows_read,
            "bronze_rows_inserted": metrics.bronze_rows_inserted,
            "silver_rows_accepted": metrics.silver_rows_accepted,
            "silver_rows_rejected": metrics.silver_rows_rejected,
            "gold_monthly_rows_upserted": metrics.gold_monthly_rows_upserted,
            "gold_latest_rows_upserted": metrics.gold_latest_rows_upserted,
        }
    finally:
        engine.dispose()


@flow(name=FLOW_NAME, retries=0)
def brasildata_medallion_flow(
    execution_mode: str | None = None,
    lookback_months: int | None = None,
) -> dict[str, Any]:
    """Flow principal BrasilData: Control -> Bronze -> Silver -> Gold -> Control."""
    logger = get_run_logger()
    settings = load_settings()

    effective_mode = (execution_mode or settings.execution_mode).upper().strip()
    if effective_mode not in VALID_EXECUTION_MODES:
        raise ValueError(
            f"execution_mode inválido: {effective_mode!r}. "
            f"Valores permitidos: {sorted(VALID_EXECUTION_MODES)}."
        )

    effective_lookback = lookback_months if lookback_months is not None else settings.lookback_months
    today = settings.today_local()
    window_start, window_end = compute_history_window(
        lookback_months=effective_lookback,
        reference_date=today,
        timezone=settings.timezone,
    )
    prefect_run_id = _resolve_prefect_run_id()

    run_ctx = start_run_task(
        settings=settings,
        execution_mode=effective_mode,
        window_start=window_start,
        window_end=window_end,
        prefect_run_id=prefect_run_id,
    )

    metrics = RunMetrics(
        source_metadata={
            "prefect_flow_run_id": str(prefect_run_id) if prefect_run_id else None,
        }
    )

    try:
        bronze_result = ingest_bronze_task(settings=settings, run_ctx=run_ctx)
        metrics.bronze_rows_read = bronze_result.rows_read
        metrics.bronze_rows_inserted = bronze_result.rows_inserted
        metrics.source_metadata.update(bronze_result.source_metadata)

        silver_result = process_silver_task(
            settings=settings,
            run_ctx=run_ctx,
            bronze_result=bronze_result,
            reference_today=today,
        )
        metrics.silver_rows_accepted = silver_result.rows_accepted
        metrics.silver_rows_rejected = silver_result.rows_rejected
        metrics.silver_rows_inserted = silver_result.rows_inserted
        metrics.silver_rows_updated = silver_result.rows_updated
        metrics.silver_rows_unchanged = silver_result.rows_unchanged
        metrics.source_metadata["series_quality"] = {
            str(k): v for k, v in silver_result.series_quality.items()
        }
        if silver_result.rejection_reasons:
            metrics.source_metadata["rejection_reasons"] = silver_result.rejection_reasons

        gold_result = consolidate_gold_task(
            settings=settings,
            run_ctx=run_ctx,
            silver_result=silver_result,
            as_of_date=today,
        )
        metrics.gold_monthly_rows_upserted = gold_result.monthly_rows_upserted
        metrics.gold_latest_rows_upserted = gold_result.latest_rows_upserted

        return finish_run_task(
            settings=settings,
            run_ctx=run_ctx,
            metrics=metrics,
        )
    except Exception as exc:
        logger.error("Falha na execução do flow %s: %s", FLOW_NAME, exc)
        engine = create_db_engine(settings)
        try:
            fail_pipeline_run(engine, run_ctx, exc, metrics=metrics)
        finally:
            engine.dispose()
        raise


def _run_startup_if_needed(settings: Settings) -> None:
    """Executa população inicial apenas quando RUN_ON_STARTUP=true e não há SUCCESS prévio."""
    engine = create_db_engine(settings)
    try:
        init_database_schema(engine)
        if not settings.run_on_startup:
            module_logger.info("RUN_ON_STARTUP=false: aguardando agendamento ou disparo manual.")
            return

        if has_successful_run(engine, execution_mode=settings.execution_mode):
            module_logger.info(
                "Execução SUCCESS no modo %s já registrada em control.pipeline_runs; "
                "pulando disparo automático de startup.",
                settings.execution_mode,
            )
            return
    finally:
        engine.dispose()

    module_logger.info(
        "Nenhuma execução SUCCESS prévia encontrada. Iniciando carga inicial (mode=%s, meses=%d)...",
        settings.execution_mode,
        settings.lookback_months,
    )
    try:
        brasildata_medallion_flow(
            execution_mode=settings.execution_mode,
            lookback_months=settings.lookback_months,
        )
    except Exception as exc:
        module_logger.error(
            "Carga inicial falhou (%s). O runner continuará ativo em flow.serve() "
            "e uma nova tentativa poderá ser feita na reinicialização ou pela UI Prefect.",
            exc,
        )


def serve_pipeline() -> None:
    """Inicializa schema, executa startup condicional e inicia `flow.serve()` contínuo."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    settings = load_settings()

    if RUNNER_READY_FILE.exists():
        RUNNER_READY_FILE.unlink()

    _run_startup_if_needed(settings)

    RUNNER_READY_FILE.write_text(f"{os.getpid()}\n", encoding="utf-8")
    module_logger.info(
        "Registrando deployment '%s' (cron='%s', tz='%s', limit=1)...",
        DEPLOYMENT_NAME,
        settings.schedule_cron,
        settings.timezone,
    )

    try:
        brasildata_medallion_flow.serve(
            name=DEPLOYMENT_NAME,
            schedules=[
                CronSchedule(
                    cron=settings.schedule_cron,
                    timezone=settings.timezone,
                )
            ],
            parameters={
                "execution_mode": settings.execution_mode,
                "lookback_months": settings.lookback_months,
            },
            limit=1,
            tags=["brasildata", "medallion", "bcb-sgs"],
            description="Pipeline Medalhão diário de indicadores econômicos brasileiros (BCB SGS).",
        )
    finally:
        if RUNNER_READY_FILE.exists():
            RUNNER_READY_FILE.unlink()


if __name__ == "__main__":
    serve_pipeline()

