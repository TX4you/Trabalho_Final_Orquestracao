#!/usr/bin/env python3
"""Script de diagnóstico das 5 séries BCB SGS e coleta opcional de amostra OFFLINE.

Uso exclusivo em ambiente QA:
    PYTHONPATH=src python scripts/diagnose_bcb_sgs.py
    PYTHONPATH=src python scripts/diagnose_bcb_sgs.py --lookback-months 12 --save-offline
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

# Permite execução direta a partir da raiz do projeto
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from brasildata.catalog import INDICATORS_CATALOG, REQUIRED_SGS_CODES  # noqa: E402
from brasildata.clients.bcb_sgs import (  # noqa: E402
    SOURCE_LIVE,
    BcbSgsAuthError,
    BcbSgsClient,
    BcbSgsError,
    compute_file_sha256,
)
from brasildata.config import compute_history_window, load_settings  # noqa: E402
from brasildata.layers.bronze import BronzeVersionRecord  # noqa: E402
from brasildata.layers.silver import (  # noqa: E402
    parse_bcb_date,
    validate_and_normalize_record,
)


@dataclass
class SeriesDiagnostic:
    """Resultado diagnóstico individual de uma série SGS."""

    sgs_code: int
    indicator_name: str
    http_status: int | None
    record_count: int
    valid_count: int
    rejected_count: int
    future_count: int
    first_date: str | None
    last_date: str | None
    auth_error: bool
    ok: bool
    error: str | None = None


def diagnose_series(
    client: BcbSgsClient,
    sgs_code: int,
    window_start: date,
    window_end: date,
    reference_today: date,
) -> tuple[SeriesDiagnostic, tuple[dict[str, Any], ...]]:
    """Executa diagnóstico completo de uma série SGS sem persistir em banco."""
    spec = INDICATORS_CATALOG[sgs_code]
    now_utc = datetime.now(timezone.utc)

    try:
        fetch_res = client.fetch_series(sgs_code, window_start, window_end)
    except BcbSgsAuthError as exc:
        return (
            SeriesDiagnostic(
                sgs_code=sgs_code,
                indicator_name=spec.name,
                http_status=None,
                record_count=0,
                valid_count=0,
                rejected_count=0,
                future_count=0,
                first_date=None,
                last_date=None,
                auth_error=True,
                ok=False,
                error=str(exc),
            ),
            (),
        )
    except BcbSgsError as exc:
        return (
            SeriesDiagnostic(
                sgs_code=sgs_code,
                indicator_name=spec.name,
                http_status=None,
                record_count=0,
                valid_count=0,
                rejected_count=0,
                future_count=0,
                first_date=None,
                last_date=None,
                auth_error=False,
                ok=False,
                error=str(exc),
            ),
            (),
        )

    valid_dates: list[date] = []
    valid_count = 0
    rejected_count = 0
    future_count = 0

    for idx, item in enumerate(fetch_res.records):
        rec = BronzeVersionRecord(
            id=idx + 1,
            sgs_code=sgs_code,
            raw_date=str(item.get("data", "")),
            raw_value=str(item.get("valor", "")),
            source_name=SOURCE_LIVE,
            execution_mode="LIVE",
            ingested_at=now_utc,
            last_seen_at=now_utc,
        )
        candidate, rej = validate_and_normalize_record(rec, reference_today=reference_today)
        if rej is not None:
            rejected_count += 1
            if rej.reason == "future_date":
                future_count += 1
        elif candidate is not None:
            valid_count += 1
            valid_dates.append(candidate.reference_date)

    # Também extrai primeira/última data bruta caso exista
    if not valid_dates and fetch_res.records:
        for item in fetch_res.records:
            try:
                valid_dates.append(parse_bcb_date(item.get("data")))
            except ValueError:
                pass

    first_date = min(valid_dates).isoformat() if valid_dates else None
    last_date = max(valid_dates).isoformat() if valid_dates else None
    ok = fetch_res.http_status == 200 and valid_count > 0 and future_count == 0

    error_msg: str | None = None
    if valid_count == 0:
        error_msg = "Nenhum registro válido retornado para a janela."
    elif future_count > 0:
        error_msg = f"Detectados {future_count} registros com data futura."

    return (
        SeriesDiagnostic(
            sgs_code=sgs_code,
            indicator_name=spec.name,
            http_status=fetch_res.http_status,
            record_count=len(fetch_res.records),
            valid_count=valid_count,
            rejected_count=rejected_count,
            future_count=future_count,
            first_date=first_date,
            last_date=last_date,
            auth_error=False,
            ok=ok,
            error=error_msg,
        ),
        fetch_res.records,
    )


def save_offline_sample(
    *,
    sample_path: Path,
    manifest_path: Path,
    series_payloads: dict[int, tuple[dict[str, Any], ...]],
    window_start: date,
    window_end: date,
    base_url: str,
) -> dict[str, Any]:
    """Salva amostra histórica real validada e gera manifesto com hash SHA-256."""
    sample_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    collected_at = datetime.now(timezone.utc).isoformat()
    sample_obj = {
        "source": SOURCE_LIVE,
        "collected_at": collected_at,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "series": {str(code): list(records) for code, records in series_payloads.items()},
    }
    sample_path.write_text(
        json.dumps(sample_obj, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    sample_sha256 = compute_file_sha256(sample_path)
    record_counts = {str(code): len(records) for code, records in series_payloads.items()}
    manifest = {
        "source": SOURCE_LIVE,
        "endpoint_template": base_url,
        "collected_at": collected_at,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "sgs_codes": list(series_payloads.keys()),
        "record_counts": record_counts,
        "total_records": sum(record_counts.values()),
        "sample_file": str(sample_path),
        "sample_sha256": sample_sha256,
    }
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Diagnóstico das 5 séries BCB SGS (execução exclusiva em QA)."
    )
    parser.add_argument(
        "--lookback-months",
        type=int,
        default=None,
        help="Quantidade de meses da janela histórica (padrão: LOOKBACK_MONTHS do .env).",
    )
    parser.add_argument(
        "--save-offline",
        action="store_true",
        help="Salva amostra real e manifesto em data/offline/ se todas as séries forem válidas.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = load_settings()
    lookback = args.lookback_months or settings.lookback_months
    today = settings.today_local()
    window_start, window_end = compute_history_window(
        lookback_months=lookback,
        reference_date=today,
        timezone=settings.timezone,
    )

    client = BcbSgsClient.from_settings(settings)
    print(f"=== Diagnóstico BCB SGS | Janela: {window_start} a {window_end} ===")

    diagnostics: list[SeriesDiagnostic] = []
    payloads: dict[int, tuple[dict[str, Any], ...]] = {}

    for idx, code in enumerate(REQUIRED_SGS_CODES):
        if idx > 0 and client.series_delay > 0:
            client.sleep_fn(client.series_delay)
        diag, records = diagnose_series(client, code, window_start, window_end, today)
        diagnostics.append(diag)
        payloads[code] = records

        status_label = "OK" if diag.ok else ("AUTH_BLOCKER" if diag.auth_error else "FALHA")
        print(
            f"[SGS {diag.sgs_code:>3}] {diag.indicator_name:<18} | {status_label:<12} | "
            f"HTTP={diag.http_status} | total={diag.record_count} | validos={diag.valid_count} | "
            f"rejeitados={diag.rejected_count} | futuros={diag.future_count} | "
            f"periodo={diag.first_date}..{diag.last_date}"
        )
        if diag.error:
            print(f"          Detalhe: {diag.error}")

    has_auth_error = any(d.auth_error for d in diagnostics)
    all_ok = all(d.ok for d in diagnostics)

    if has_auth_error:
        print("\nBLOQUEADOR: Falha de autenticação/autorização (HTTP 401/403) detectada.")
        return 2

    if not all_ok:
        print("\nFALHA: Uma ou mais séries não passaram na validação. Amostra OFFLINE não foi salva.")
        return 1

    if args.save_offline:
        manifest = save_offline_sample(
            sample_path=settings.offline_sample_path,
            manifest_path=settings.offline_manifest_path,
            series_payloads=payloads,
            window_start=window_start,
            window_end=window_end,
            base_url=settings.bcb_sgs_base_url,
        )
        print(
            f"\nAmostra OFFLINE salva com sucesso em '{settings.offline_sample_path}' "
            f"(SHA-256: {manifest['sample_sha256']}, total={manifest['total_records']})."
        )

    print("\nSUCESSO: Todas as 5 séries BCB SGS foram validadas.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

