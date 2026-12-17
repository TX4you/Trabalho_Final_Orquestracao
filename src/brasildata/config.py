"""Configuração centralizada e utilitários de janela temporal do BrasilData."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

VALID_EXECUTION_MODES = frozenset({"LIVE", "OFFLINE"})
MAX_LOOKBACK_MONTHS = 120  # Limite seguro (10 anos) compatível com API BCB SGS
MAX_API_WINDOW_DAYS = 3650
DEFAULT_TIMEZONE = "America/Sao_Paulo"


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    """Configurações tipadas carregadas de variáveis de ambiente."""

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "brasildata"
    postgres_prefect_db: str = "prefect"
    postgres_user: str = "brasildata"
    postgres_password: str = "brasildata_dev"

    execution_mode: str = "LIVE"
    lookback_months: int = 12
    run_on_startup: bool = True
    schedule_cron: str = "0 19 * * *"
    timezone: str = DEFAULT_TIMEZONE

    bcb_sgs_base_url: str = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
    bcb_http_connect_timeout: float = 10.0
    bcb_http_read_timeout: float = 30.0
    bcb_http_max_retries: int = 3
    bcb_http_backoff_base: float = 2.0
    bcb_http_max_retry_after: float = 60.0
    bcb_http_series_delay: float = 0.5

    offline_sample_path: Path = Path("data/offline/bcb_sgs_sample.json")
    offline_manifest_path: Path = Path("data/offline/manifest.json")

    def __post_init__(self) -> None:
        mode = self.execution_mode.upper().strip()
        if mode not in VALID_EXECUTION_MODES:
            raise ValueError(
                f"EXECUTION_MODE inválido: {self.execution_mode!r}. "
                f"Valores permitidos: {sorted(VALID_EXECUTION_MODES)}"
            )
        object.__setattr__(self, "execution_mode", mode)

        if not (1 <= self.lookback_months <= MAX_LOOKBACK_MONTHS):
            raise ValueError(
                f"LOOKBACK_MONTHS deve estar entre 1 e {MAX_LOOKBACK_MONTHS}, "
                f"recebido: {self.lookback_months}"
            )
        if self.bcb_http_connect_timeout <= 0 or self.bcb_http_read_timeout <= 0:
            raise ValueError("Timeouts HTTP devem ser maiores que zero.")
        if self.bcb_http_max_retries < 0:
            raise ValueError("BCB_HTTP_MAX_RETRIES não pode ser negativo.")
        if self.bcb_http_max_retry_after <= 0:
            raise ValueError("BCB_HTTP_MAX_RETRY_AFTER deve ser maior que zero.")

        # Valida existência do timezone configurado
        ZoneInfo(self.timezone)

    @property
    def database_url(self) -> str:
        """URL SQLAlchemy síncrona (psycopg v3) para o banco principal."""
        return (
            f"postgresql+psycopg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def tzinfo(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)

    def today_local(self) -> date:
        """Retorna a data atual no fuso horário configurado."""
        return datetime.now(self.tzinfo).date()


def load_settings(env_file: str | Path | None = None) -> Settings:
    """Carrega configurações a partir do ambiente (e opcionalmente de um .env)."""
    if env_file is not None:
        load_dotenv(dotenv_path=env_file, override=False)
    else:
        load_dotenv(override=False)

    return Settings(
        postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
        postgres_db=os.getenv("POSTGRES_DB", "brasildata"),
        postgres_prefect_db=os.getenv("POSTGRES_PREFECT_DB", "prefect"),
        postgres_user=os.getenv("POSTGRES_USER", "brasildata"),
        postgres_password=os.getenv("POSTGRES_PASSWORD", "brasildata_dev"),
        execution_mode=os.getenv("EXECUTION_MODE", "LIVE"),
        lookback_months=int(os.getenv("LOOKBACK_MONTHS", "12")),
        run_on_startup=_parse_bool(os.getenv("RUN_ON_STARTUP"), True),
        schedule_cron=os.getenv("SCHEDULE_CRON", "0 19 * * *").strip().strip('"').strip("'"),
        timezone=os.getenv("TZ", DEFAULT_TIMEZONE),
        bcb_sgs_base_url=os.getenv(
            "BCB_SGS_BASE_URL",
            "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados",
        ),
        bcb_http_connect_timeout=float(os.getenv("BCB_HTTP_CONNECT_TIMEOUT", "10")),
        bcb_http_read_timeout=float(os.getenv("BCB_HTTP_READ_TIMEOUT", "30")),
        bcb_http_max_retries=int(os.getenv("BCB_HTTP_MAX_RETRIES", "3")),
        bcb_http_backoff_base=float(os.getenv("BCB_HTTP_BACKOFF_BASE", "2.0")),
        bcb_http_max_retry_after=float(os.getenv("BCB_HTTP_MAX_RETRY_AFTER", "60")),
        bcb_http_series_delay=float(os.getenv("BCB_HTTP_SERIES_DELAY", "0.5")),
        offline_sample_path=Path(
            os.getenv("OFFLINE_SAMPLE_PATH", "data/offline/bcb_sgs_sample.json")
        ),
        offline_manifest_path=Path(
            os.getenv("OFFLINE_MANIFEST_PATH", "data/offline/manifest.json")
        ),
    )


def compute_history_window(
    lookback_months: int = 12,
    reference_date: date | None = None,
    timezone: str = DEFAULT_TIMEZONE,
) -> tuple[date, date]:
    """Calcula janela [window_start, window_end] iniciando no 1º dia do mês.

    Iniciar no 1º dia do mês evita truncamento artificial do primeiro mês da janela,
    preservando a integridade de agregações mensais (em especial o CDI composto).
    """
    if not (1 <= lookback_months <= MAX_LOOKBACK_MONTHS):
        raise ValueError(
            f"lookback_months deve estar entre 1 e {MAX_LOOKBACK_MONTHS}."
        )

    end_date = reference_date or datetime.now(ZoneInfo(timezone)).date()
    total_months = end_date.year * 12 + (end_date.month - 1) - lookback_months
    start_year, start_month_zero = divmod(total_months, 12)
    start_date = date(start_year, start_month_zero + 1, 1)

    if (end_date - start_date).days > MAX_API_WINDOW_DAYS:
        raise ValueError(
            f"Janela solicitada ({start_date} a {end_date}) excede o limite de "
            f"{MAX_API_WINDOW_DAYS} dias da API BCB SGS."
        )

    return start_date, end_date

