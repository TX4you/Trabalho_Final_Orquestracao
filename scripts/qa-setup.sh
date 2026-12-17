#!/usr/bin/env bash
# =============================================================================
# BrasilData — Setup e Diagnóstico Prévio em QA (execução exclusiva em QA)
# =============================================================================
set -Eeuo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

log() {
    printf '[QA-SETUP] %s\n' "$*"
}

fail() {
    printf '[QA-SETUP][ERRO] %s\n' "$*" >&2
    exit 1
}

trap 'fail "Falha inesperada na linha $LINENO."' ERR

check_prerequisites() {
    command -v docker >/dev/null 2>&1 || fail "Docker não encontrado no PATH."
    docker info >/dev/null 2>&1 || fail "Daemon do Docker não está acessível."
    docker compose version >/dev/null 2>&1 || fail "Docker Compose v2 não disponível."
    log "Pré-requisitos Docker e Docker Compose v2 verificados."
}

ensure_env_file() {
    if [[ ! -f ".env" ]]; then
        [[ -f ".env.example" ]] || fail "Arquivo .env.example não encontrado."
        cp .env.example .env
        log "Arquivo .env criado a partir de .env.example."
    else
        log "Arquivo .env já existe — preservado sem sobrescrita."
    fi
}

read_env_var() {
    local key="$1"
    local default_val="$2"
    local val
    val="$(grep -E "^${key}=" .env 2>/dev/null | tail -n 1 | cut -d'=' -f2- | tr -d '"' | tr -d "'" || true)"
    printf '%s' "${val:-$default_val}"
}

check_port_free() {
    local port="$1"
    local label="$2"
    if command -v ss >/dev/null 2>&1; then
        if ss -ltn "sport = :${port}" 2>/dev/null | grep -q ":${port}"; then
            fail "Porta ${port} (${label}) já está em uso no host. Ajuste no .env."
        fi
    elif command -v lsof >/dev/null 2>&1; then
        if lsof -iTCP:"${port}" -sTCP:LISTEN >/dev/null 2>&1; then
            fail "Porta ${port} (${label}) já está em uso no host. Ajuste no .env."
        fi
    fi
}

wait_for_service_health() {
    local service="$1"
    local timeout_sec="$2"
    local elapsed=0

    log "Aguardando serviço '${service}' ficar saudável (timeout: ${timeout_sec}s)..."
    while (( elapsed < timeout_sec )); do
        local cid status
        cid="$(docker compose ps -q "$service" 2>/dev/null || true)"
        if [[ -n "$cid" ]]; then
            status="$(docker inspect --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || true)"
            if [[ "$status" == "healthy" ]]; then
                log "Serviço '${service}' saudável (${elapsed}s)."
                return 0
            fi
            if [[ "$status" == "exited" || "$status" == "dead" ]]; then
                fail "Serviço '${service}' encerrou inesperadamente (status=${status})."
            fi
        fi
        sleep 5
        elapsed=$((elapsed + 5))
    done

    fail "Timeout aguardando serviço '${service}' ficar saudável após ${timeout_sec}s."
}

main() {
    check_prerequisites
    ensure_env_file

    local prefect_port streamlit_port
    prefect_port="$(read_env_var "PREFECT_PORT" "4200")"
    streamlit_port="$(read_env_var "STREAMLIT_PORT" "8501")"

    check_port_free "$prefect_port" "Prefect UI"
    check_port_free "$streamlit_port" "Streamlit Dashboard"
    log "Portas ${prefect_port} e ${streamlit_port} disponíveis."

    log "Construindo imagem Docker do BrasilData..."
    docker compose build

    log "Executando diagnóstico das 5 séries BCB SGS e coletando amostra OFFLINE real..."
    mkdir -p data/offline
    docker compose run --rm --no-deps pipeline-runner \
        python scripts/diagnose_bcb_sgs.py --save-offline

    [[ -f "data/offline/bcb_sgs_sample.json" && -f "data/offline/manifest.json" ]] \
        || fail "Amostra OFFLINE ou manifesto não foram persistidos em data/offline/."
    log "Diagnóstico aprovado e amostra OFFLINE persistida em data/offline/."

    log "Inicializando os 4 serviços do Docker Compose..."
    docker compose up -d

    wait_for_service_health "postgres" 60
    wait_for_service_health "prefect-server" 90
    wait_for_service_health "pipeline-runner" 150
    wait_for_service_health "dashboard" 60

    log "Status atual dos containers:"
    docker compose ps

    log "Ambiente pronto:"
    log "  Prefect UI : http://localhost:${prefect_port}"
    log "  BrasilData : http://localhost:${streamlit_port}"
}

main "$@"

