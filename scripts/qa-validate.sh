#!/usr/bin/env bash
# =============================================================================
# BrasilData — Validação Não-Destrutiva em QA (execução exclusiva em QA)
# =============================================================================
set -Eeuo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

PASS_COUNT=0
FAIL_COUNT=0

log() {
    printf '[QA-VALIDATE] %s\n' "$*"
}

record_pass() {
    PASS_COUNT=$((PASS_COUNT + 1))
    printf '[PASS] %s\n' "$*"
}

record_fail() {
    FAIL_COUNT=$((FAIL_COUNT + 1))
    printf '[FAIL] %s\n' "$*" >&2
}

read_env_var() {
    local key="$1"
    local default_val="$2"
    local val=""
    if [[ -f ".env" ]]; then
        val="$(grep -E "^${key}=" .env 2>/dev/null | tail -n 1 | cut -d'=' -f2- | tr -d '"' | tr -d "'" || true)"
    fi
    printf '%s' "${val:-$default_val}"
}

check_http() {
    local url="$1"
    local label="$2"
    if command -v curl >/dev/null 2>&1; then
        if curl -fsS --max-time 10 "$url" >/dev/null 2>&1; then
            record_pass "$label ($url)"
        else
            record_fail "$label indisponível em $url"
        fi
    else
        if docker compose exec -T pipeline-runner python -c \
            "import urllib.request; urllib.request.urlopen('${url}', timeout=10)" >/dev/null 2>&1; then
            record_pass "$label ($url)"
        else
            record_fail "$label indisponível em $url"
        fi
    fi
}

main() {
    command -v docker >/dev/null 2>&1 || { record_fail "Docker não encontrado."; exit 1; }
    docker compose version >/dev/null 2>&1 || { record_fail "Docker Compose v2 não disponível."; exit 1; }

    local pg_user pg_db prefect_port streamlit_port
    pg_user="$(read_env_var "POSTGRES_USER" "brasildata")"
    pg_db="$(read_env_var "POSTGRES_DB" "brasildata")"
    prefect_port="$(read_env_var "PREFECT_PORT" "4200")"
    streamlit_port="$(read_env_var "STREAMLIT_PORT" "8501")"

    log "1. Verificando os 4 serviços Docker Compose..."
    local svc cid status
    for svc in postgres prefect-server pipeline-runner dashboard; do
        cid="$(docker compose ps -q "$svc" 2>/dev/null || true)"
        if [[ -z "$cid" ]]; then
            record_fail "Serviço '${svc}' não está em execução."
            continue
        fi
        status="$(docker inspect --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || true)"
        if [[ "$status" == "healthy" ]]; then
            record_pass "Serviço '${svc}' saudável."
        else
            record_fail "Serviço '${svc}' não está saudável (status=${status})."
        fi
    done

    log "2. Executando testes unitários dentro do container pipeline-runner..."
    if docker compose exec -T pipeline-runner python -m unittest discover -s tests -v; then
        record_pass "Suíte de testes unitários aprovada."
    else
        record_fail "Falha na suíte de testes unitários."
    fi

    log "3. Verificando API Prefect e healthcheck Streamlit..."
    check_http "http://localhost:${prefect_port}/api/health" "Prefect Server API"
    check_http "http://localhost:${streamlit_port}/_stcore/health" "Streamlit Dashboard Health"

    log "4. Consultando PostgreSQL (contagens por camada, indicador e última execução)..."
    if ! docker compose exec -T postgres psql -U "$pg_user" -d "$pg_db" -v ON_ERROR_STOP=1 -c "
        SELECT 'bronze.raw_indicators' AS tabela, COUNT(*) AS registros FROM bronze.raw_indicators
        UNION ALL SELECT 'silver.indicators', COUNT(*) FROM silver.indicators
        UNION ALL SELECT 'gold.monthly_indicators', COUNT(*) FROM gold.monthly_indicators
        UNION ALL SELECT 'gold.latest_indicators', COUNT(*) FROM gold.latest_indicators
        UNION ALL SELECT 'control.pipeline_runs', COUNT(*) FROM control.pipeline_runs;
    "; then
        record_fail "Erro ao consultar contagens por camada no PostgreSQL."
    else
        record_pass "Contagens por camada consultadas com sucesso."
    fi

    if ! docker compose exec -T postgres psql -U "$pg_user" -d "$pg_db" -v ON_ERROR_STOP=1 -c "
        SELECT sgs_code, indicator_name, COUNT(*) AS registros,
               MIN(reference_date) AS primeira_data, MAX(reference_date) AS ultima_data
        FROM silver.indicators
        GROUP BY sgs_code, indicator_name
        ORDER BY sgs_code;
    "; then
        record_fail "Erro ao consultar distribuição por indicador na Silver."
    else
        local ind_count
        ind_count="$(docker compose exec -T postgres psql -U "$pg_user" -d "$pg_db" -tAc \
            "SELECT COUNT(DISTINCT sgs_code) FROM silver.indicators;" | tr -d '[:space:]' || echo "0")"
        if [[ "$ind_count" == "5" ]]; then
            record_pass "Todos os 5 indicadores obrigatórios presentes na camada Silver."
        else
            record_fail "Esperados 5 indicadores na Silver, encontrados: ${ind_count}."
        fi
    fi

    log "5. Última execução e métricas de qualidade (control.pipeline_runs)..."
    if ! docker compose exec -T postgres psql -U "$pg_user" -d "$pg_db" -v ON_ERROR_STOP=1 -c "
        SELECT run_id, execution_mode, status, started_at, duration_seconds,
               bronze_rows_read, bronze_rows_inserted,
               silver_rows_accepted, silver_rows_rejected,
               gold_monthly_rows_upserted, gold_latest_rows_upserted
        FROM control.pipeline_runs
        ORDER BY started_at DESC
        LIMIT 5;
    "; then
        record_fail "Erro ao consultar control.pipeline_runs."
    else
        local last_status
        last_status="$(docker compose exec -T postgres psql -U "$pg_user" -d "$pg_db" -tAc \
            "SELECT status FROM control.pipeline_runs ORDER BY started_at DESC LIMIT 1;" | tr -d '[:space:]' || echo "")"
        if [[ "$last_status" == "SUCCESS" ]]; then
            record_pass "Última execução registrada com status SUCCESS."
        else
            record_fail "Última execução não está em SUCCESS (status=${last_status:-VAZIO})."
        fi
    fi

    printf '\n=============================================\n'
    printf 'RESUMO QA: PASS=%d | FAIL=%d\n' "$PASS_COUNT" "$FAIL_COUNT"
    if (( FAIL_COUNT == 0 )); then
        printf 'RESULTADO FINAL: PASS\n'
        printf '=============================================\n'
        exit 0
    else
        printf 'RESULTADO FINAL: FAIL\n'
        printf '=============================================\n'
        exit 1
    fi
}

main "$@"

