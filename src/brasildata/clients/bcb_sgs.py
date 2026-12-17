"""Cliente resiliente para API pública BCB SGS (LIVE) e leitor validado (OFFLINE).

Política de retry em nível único:
- O retry de falhas HTTP transitórias (429, 5xx, timeout, conexão) é executado
  exclusivamente nesta camada, respeitando o cabeçalho Retry-After limitado a
  `max_retry_after`.
- Na integração com Prefect (DEV 03), a task Bronze deve usar `retries=0` para
  evitar multiplicação de tentativas, ou configurar `max_retries=0` no cliente.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable

import requests

from brasildata.catalog import REQUIRED_SGS_CODES, get_indicator
from brasildata.config import MAX_API_WINDOW_DAYS, Settings

logger = logging.getLogger(__name__)

SOURCE_LIVE = "BCB_SGS_API"
SOURCE_OFFLINE = "BCB_SGS_OFFLINE_SAMPLE"


class BcbSgsError(Exception):
    """Erro base do cliente BCB SGS."""


class BcbSgsTransientError(BcbSgsError):
    """Erro transitório elegível a retry (429, 5xx, timeout, conexão)."""


class BcbSgsAuthError(BcbSgsError):
    """Erro de autenticação/autorização (401/403) — potencial bloqueador."""


class BcbSgsPermanentError(BcbSgsError):
    """Erro definitivo não elegível a retry (4xx, payload JSON inválido)."""


class OfflineSampleError(BcbSgsError):
    """Erro de ausência, corrupção ou inconsistência da amostra OFFLINE."""


@dataclass(frozen=True)
class SeriesFetchResult:
    """Resultado padronizado da coleta de uma série SGS."""

    sgs_code: int
    records: tuple[dict[str, Any], ...]
    http_status: int | None
    source_name: str
    execution_mode: str
    attempts: int


@dataclass(frozen=True)
class OfflineSampleBundle:
    """Pacote validado contendo manifesto e registros reais da amostra OFFLINE."""

    manifest: dict[str, Any]
    series_data: dict[int, tuple[dict[str, Any], ...]]


def parse_retry_after(header_value: str | None, max_retry_after: float) -> float | None:
    """Interpreta cabeçalho Retry-After (segundos ou HTTP-date) com teto seguro."""
    if not header_value:
        return None
    raw = header_value.strip()
    try:
        seconds = float(raw)
        if seconds < 0:
            return 0.0
        return min(seconds, max_retry_after)
    except ValueError:
        pass

    try:
        target_dt = parsedate_to_datetime(raw)
        if target_dt.tzinfo is None:
            target_dt = target_dt.replace(tzinfo=timezone.utc)
        delta = (target_dt - datetime.now(timezone.utc)).total_seconds()
        return min(max(delta, 0.0), max_retry_after)
    except (TypeError, ValueError):
        return None


def validate_sgs_payload(sgs_code: int, payload: Any) -> tuple[dict[str, Any], ...]:
    """Valida que o retorno JSON da API SGS é lista de objetos com chaves data/valor."""
    if not isinstance(payload, list):
        raise BcbSgsPermanentError(
            f"Série {sgs_code}: payload JSON inválido — esperado lista, "
            f"recebido {type(payload).__name__}."
        )

    validated: list[dict[str, Any]] = []
    for idx, item in enumerate(payload):
        if not isinstance(item, dict):
            raise BcbSgsPermanentError(
                f"Série {sgs_code}: item #{idx} não é objeto JSON ({type(item).__name__})."
            )
        if "data" not in item or "valor" not in item:
            raise BcbSgsPermanentError(
                f"Série {sgs_code}: item #{idx} sem chaves obrigatórias 'data' e 'valor'."
            )
        validated.append({"data": item["data"], "valor": item["valor"]})

    return tuple(validated)


def validate_date_window(window_start: date, window_end: date) -> None:
    """Garante janela cronologicamente válida e dentro dos limites da API BCB SGS."""
    if window_start > window_end:
        raise ValueError(
            f"Janela inválida: dataInicial ({window_start}) > dataFinal ({window_end})."
        )
    if (window_end - window_start).days > MAX_API_WINDOW_DAYS:
        raise ValueError(
            f"Janela de {(window_end - window_start).days} dias excede o limite "
            f"máximo permitido ({MAX_API_WINDOW_DAYS} dias)."
        )


class BcbSgsClient:
    """Cliente HTTP para a API pública SGS do Banco Central (sem autenticação)."""

    def __init__(
        self,
        base_url: str = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados",
        connect_timeout: float = 10.0,
        read_timeout: float = 30.0,
        max_retries: int = 3,
        backoff_base: float = 2.0,
        max_retry_after: float = 60.0,
        series_delay: float = 0.5,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        log: Any | None = None,
    ) -> None:
        self.base_url = base_url
        self.timeout = (connect_timeout, read_timeout)
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.max_retry_after = max_retry_after
        self.series_delay = series_delay
        self.session = session or requests.Session()
        self.sleep_fn = sleep_fn
        self.log = log or logger
        self.session.headers.setdefault("Accept", "application/json")
        self.session.headers.setdefault("User-Agent", "BrasilData/0.3 (Academic Pipeline)")

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        log: Any | None = None,
    ) -> "BcbSgsClient":
        return cls(
            base_url=settings.bcb_sgs_base_url,
            connect_timeout=settings.bcb_http_connect_timeout,
            read_timeout=settings.bcb_http_read_timeout,
            max_retries=settings.bcb_http_max_retries,
            backoff_base=settings.bcb_http_backoff_base,
            max_retry_after=settings.bcb_http_max_retry_after,
            series_delay=settings.bcb_http_series_delay,
            session=session,
            sleep_fn=sleep_fn,
            log=log,
        )

    def build_url(self, sgs_code: int) -> str:
        return self.base_url.format(codigo=sgs_code)

    def fetch_series(
        self,
        sgs_code: int,
        window_start: date,
        window_end: date,
    ) -> SeriesFetchResult:
        """Consulta uma série SGS com retry em nível único para falhas transitórias."""
        get_indicator(sgs_code)  # Valida que o indicador pertence ao catálogo
        validate_date_window(window_start, window_end)

        url = self.build_url(sgs_code)
        params = {
            "formato": "json",
            "dataInicial": window_start.strftime("%d/%m/%Y"),
            "dataFinal": window_end.strftime("%d/%m/%Y"),
        }

        total_attempts = self.max_retries + 1
        last_error: Exception | None = None

        for attempt in range(1, total_attempts + 1):
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
            except (requests.Timeout, requests.ConnectionError) as exc:
                failure_type = "timeout" if isinstance(exc, requests.Timeout) else "connection_error"
                last_error = BcbSgsTransientError(
                    f"Série {sgs_code}: falha {failure_type} na tentativa "
                    f"{attempt}/{total_attempts}: {exc}"
                )
                if attempt < total_attempts:
                    delay = min(self.backoff_base ** attempt, self.max_retry_after)
                    self.log.warning(
                        "[HTTP] sgs=%s tentativa=%d/%d falha=%s espera=%.1fs resultado=RETRYING",
                        sgs_code,
                        attempt,
                        total_attempts,
                        failure_type,
                        delay,
                    )
                    self.sleep_fn(delay)
                    continue
                self.log.error(
                    "[HTTP] sgs=%s tentativa=%d/%d falha=%s espera=0.0s resultado=FAILED",
                    sgs_code,
                    attempt,
                    total_attempts,
                    failure_type,
                )
                raise last_error from exc
            except requests.RequestException as exc:
                self.log.error(
                    "[HTTP] sgs=%s tentativa=%d/%d falha=request_exception espera=0.0s resultado=FAILED",
                    sgs_code,
                    attempt,
                    total_attempts,
                )
                raise BcbSgsPermanentError(
                    f"Série {sgs_code}: erro HTTP definitivo: {exc}"
                ) from exc

            status = response.status_code

            if status in (401, 403):
                self.log.error(
                    "[HTTP] sgs=%s tentativa=%d/%d falha=http_%d_auth espera=0.0s resultado=FAILED",
                    sgs_code,
                    attempt,
                    total_attempts,
                    status,
                )
                raise BcbSgsAuthError(
                    f"Série {sgs_code}: API BCB SGS retornou HTTP {status} "
                    "(autenticação/autorização inesperada — registrar como bloqueador)."
                )

            if status == 429 or 500 <= status <= 599:
                failure_type = "http_429" if status == 429 else f"http_{status}"
                retry_after = (
                    parse_retry_after(response.headers.get("Retry-After"), self.max_retry_after)
                    if status == 429
                    else None
                )
                delay = (
                    retry_after
                    if retry_after is not None
                    else min(self.backoff_base ** attempt, self.max_retry_after)
                )
                last_error = BcbSgsTransientError(
                    f"Série {sgs_code}: HTTP {status} transitório na tentativa "
                    f"{attempt}/{total_attempts}."
                )
                if attempt < total_attempts:
                    self.log.warning(
                        "[HTTP] sgs=%s tentativa=%d/%d falha=%s espera=%.1fs resultado=RETRYING",
                        sgs_code,
                        attempt,
                        total_attempts,
                        failure_type,
                        delay,
                    )
                    self.sleep_fn(delay)
                    continue
                self.log.error(
                    "[HTTP] sgs=%s tentativa=%d/%d falha=%s espera=0.0s resultado=FAILED",
                    sgs_code,
                    attempt,
                    total_attempts,
                    failure_type,
                )
                raise last_error

            if status != 200:
                snippet = (response.text or "")[:200].strip()
                self.log.error(
                    "[HTTP] sgs=%s tentativa=%d/%d falha=http_%d_permanent espera=0.0s resultado=FAILED",
                    sgs_code,
                    attempt,
                    total_attempts,
                    status,
                )
                raise BcbSgsPermanentError(
                    f"Série {sgs_code}: HTTP {status} definitivo. Resposta: {snippet!r}"
                )

            try:
                payload = response.json()
            except ValueError as exc:
                self.log.error(
                    "[HTTP] sgs=%s tentativa=%d/%d falha=invalid_json espera=0.0s resultado=FAILED",
                    sgs_code,
                    attempt,
                    total_attempts,
                )
                raise BcbSgsPermanentError(
                    f"Série {sgs_code}: resposta HTTP 200 com JSON malformado."
                ) from exc

            records = validate_sgs_payload(sgs_code, payload)
            self.log.info(
                "[HTTP] sgs=%s tentativa=%d/%d falha=none espera=0.0s resultado=SUCCESS registros=%d",
                sgs_code,
                attempt,
                total_attempts,
                len(records),
            )
            return SeriesFetchResult(
                sgs_code=sgs_code,
                records=records,
                http_status=status,
                source_name=SOURCE_LIVE,
                execution_mode="LIVE",
                attempts=attempt,
            )

        assert last_error is not None
        raise last_error

    def fetch_all_series(
        self,
        window_start: date,
        window_end: date,
        sgs_codes: tuple[int, ...] = REQUIRED_SGS_CODES,
    ) -> dict[int, SeriesFetchResult]:
        """Consulta todas as séries solicitadas respeitando pausa cortês entre chamadas."""
        results: dict[int, SeriesFetchResult] = {}
        for idx, code in enumerate(sgs_codes):
            if idx > 0 and self.series_delay > 0:
                self.sleep_fn(self.series_delay)
            results[code] = self.fetch_series(code, window_start, window_end)
        return results


def compute_file_sha256(file_path: Path) -> str:
    """Calcula hash SHA-256 hexadecimal de um arquivo em streaming."""
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_offline_sample(
    sample_path: Path,
    manifest_path: Path,
    required_codes: tuple[int, ...] = REQUIRED_SGS_CODES,
) -> OfflineSampleBundle:
    """Carrega e valida integridade da amostra histórica real OFFLINE e seu manifesto."""
    if not manifest_path.exists():
        raise OfflineSampleError(
            f"Manifesto OFFLINE não encontrado em '{manifest_path}'. "
            "Execute scripts/diagnose_bcb_sgs.py --save-offline em QA para gerar a amostra real."
        )
    if not sample_path.exists():
        raise OfflineSampleError(
            f"Arquivo de amostra OFFLINE não encontrado em '{sample_path}'."
        )

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise OfflineSampleError(f"Manifesto OFFLINE corrompido (JSON inválido): {exc}") from exc

    if not isinstance(manifest, dict):
        raise OfflineSampleError("Manifesto OFFLINE inválido: raiz deve ser um objeto JSON.")

    required_manifest_fields = {
        "source",
        "collected_at",
        "window_start",
        "window_end",
        "sgs_codes",
        "record_counts",
        "total_records",
        "sample_sha256",
    }
    missing = required_manifest_fields - set(manifest.keys())
    if missing:
        raise OfflineSampleError(
            f"Manifesto OFFLINE incompleto — campos ausentes: {sorted(missing)}."
        )

    actual_sha256 = compute_file_sha256(sample_path)
    expected_sha256 = str(manifest["sample_sha256"]).strip().lower()
    if actual_sha256 != expected_sha256:
        raise OfflineSampleError(
            "Integridade da amostra OFFLINE comprometida: SHA-256 divergente "
            f"(esperado={expected_sha256}, obtido={actual_sha256})."
        )

    try:
        raw_sample = json.loads(sample_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise OfflineSampleError(f"Amostra OFFLINE corrompida (JSON inválido): {exc}") from exc

    if not isinstance(raw_sample, dict) or not isinstance(raw_sample.get("series"), dict):
        raise OfflineSampleError(
            "Amostra OFFLINE inválida: esperado objeto JSON com chave 'series'."
        )

    series_map = raw_sample["series"]
    parsed_series: dict[int, tuple[dict[str, Any], ...]] = {}
    total_count = 0
    manifest_counts = manifest.get("record_counts", {})

    for code in required_codes:
        key = str(code)
        if key not in series_map:
            raise OfflineSampleError(
                f"Amostra OFFLINE incompleta: série obrigatória SGS {code} ausente."
            )
        records = validate_sgs_payload(code, series_map[key])
        if not records:
            raise OfflineSampleError(
                f"Amostra OFFLINE inválida: série obrigatória SGS {code} está vazia."
            )
        expected_count = manifest_counts.get(key)
        if expected_count is not None and int(expected_count) != len(records):
            raise OfflineSampleError(
                f"Amostra OFFLINE inconsistente para SGS {code}: "
                f"manifesto={expected_count}, arquivo={len(records)}."
            )
        parsed_series[code] = records
        total_count += len(records)

    if int(manifest["total_records"]) != total_count:
        raise OfflineSampleError(
            f"Total de registros divergente no manifesto OFFLINE "
            f"(manifesto={manifest['total_records']}, arquivo={total_count})."
        )

    return OfflineSampleBundle(manifest=manifest, series_data=parsed_series)

