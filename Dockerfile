# =============================================================================
# BrasilData — Imagem única Python 3.12 para Prefect Server, Runner, Dashboard e QA
# =============================================================================
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src \
    TZ=America/Sao_Paulo

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src/ /app/src/
COPY sql/ /app/sql/
COPY scripts/ /app/scripts/
COPY tests/ /app/tests/

# Garante diretório OFFLINE mesmo antes da coleta real em QA (sem falhar o build)
RUN mkdir -p /app/data/offline

