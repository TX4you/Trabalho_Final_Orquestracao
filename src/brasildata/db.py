"""Acesso ao PostgreSQL via SQLAlchemy 2.0 e inicialização idempotente de DDL."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine

from brasildata.config import Settings

DEFAULT_SCHEMA_SQL_PATH = Path(__file__).resolve().parents[2] / "sql" / "init_schema.sql"


def create_db_engine(settings: Settings) -> Engine:
    """Cria engine SQLAlchemy com pool enxuto e verificação de conexão."""
    return create_engine(
        settings.database_url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=5,
        future=True,
    )


@contextmanager
def transaction(engine: Engine) -> Iterator[Connection]:
    """Abre conexão transacional atômica (commit em sucesso, rollback em erro)."""
    with engine.begin() as conn:
        yield conn


def init_database_schema(
    engine: Engine,
    schema_sql_path: Path = DEFAULT_SCHEMA_SQL_PATH,
) -> None:
    """Executa o script DDL idempotente (sql/init_schema.sql) em transação."""
    if not schema_sql_path.exists():
        raise FileNotFoundError(f"Arquivo DDL não encontrado: {schema_sql_path}")

    ddl_sql = schema_sql_path.read_text(encoding="utf-8")
    statements = [stmt.strip() for stmt in ddl_sql.split(";") if stmt.strip()]

    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))

