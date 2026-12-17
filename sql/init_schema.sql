-- =============================================================================
-- BrasilData — DDL Idempotente (Schemas: control, bronze, silver, gold)
-- PostgreSQL 16 | Valores economicos em NUMERIC(18, 6) | TIMESTAMPTZ
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS control;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- -----------------------------------------------------------------------------
-- 1. CONTROL: Auditoria e observabilidade de execucoes
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.pipeline_runs (
    run_id UUID PRIMARY KEY,
    flow_name VARCHAR(100) NOT NULL,
    execution_mode VARCHAR(10) NOT NULL CHECK (execution_mode IN ('LIVE', 'OFFLINE')),
    status VARCHAR(20) NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ NULL,
    duration_seconds NUMERIC(12, 3) NULL,
    window_start DATE NOT NULL,
    window_end DATE NOT NULL,
    bronze_rows_read INTEGER NOT NULL DEFAULT 0,
    bronze_rows_inserted INTEGER NOT NULL DEFAULT 0,
    silver_rows_accepted INTEGER NOT NULL DEFAULT 0,
    silver_rows_rejected INTEGER NOT NULL DEFAULT 0,
    silver_rows_inserted INTEGER NOT NULL DEFAULT 0,
    silver_rows_updated INTEGER NOT NULL DEFAULT 0,
    silver_rows_unchanged INTEGER NOT NULL DEFAULT 0,
    gold_monthly_rows_upserted INTEGER NOT NULL DEFAULT 0,
    gold_latest_rows_upserted INTEGER NOT NULL DEFAULT 0,
    source_metadata JSONB NULL,
    error_message TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started_at
    ON control.pipeline_runs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON control.pipeline_runs (status, started_at DESC);

-- -----------------------------------------------------------------------------
-- 2. BRONZE: Ingestao bruta com idempotencia e rastreamento de revisoes A->B->A
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.raw_indicators (
    id BIGSERIAL PRIMARY KEY,
    sgs_code INTEGER NOT NULL,
    raw_date VARCHAR(20) NOT NULL,
    raw_value VARCHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    payload_hash CHAR(64) NOT NULL,
    source_name VARCHAR(50) NOT NULL,
    execution_mode VARCHAR(10) NOT NULL CHECK (execution_mode IN ('LIVE', 'OFFLINE')),
    run_id UUID NOT NULL REFERENCES control.pipeline_runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_run_id UUID NOT NULL REFERENCES control.pipeline_runs(run_id),
    seen_count INTEGER NOT NULL DEFAULT 1 CHECK (seen_count >= 1),
    CONSTRAINT uq_bronze_raw_indicator_version
        UNIQUE (sgs_code, raw_date, payload_hash, execution_mode)
);

CREATE INDEX IF NOT EXISTS idx_bronze_sgs_date_selection
    ON bronze.raw_indicators (sgs_code, raw_date, execution_mode, last_seen_at DESC, ingested_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_bronze_sgs_ingested
    ON bronze.raw_indicators (sgs_code, ingested_at DESC);

-- -----------------------------------------------------------------------------
-- 3. SILVER: Dados normalizados, validados e deduplicados
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.indicators (
    sgs_code INTEGER NOT NULL,
    reference_date DATE NOT NULL,
    indicator_name VARCHAR(100) NOT NULL,
    value NUMERIC(18, 6) NOT NULL,
    unit VARCHAR(30) NOT NULL,
    periodicity VARCHAR(20) NOT NULL CHECK (periodicity IN ('DIARIA', 'MENSAL')),
    source_name VARCHAR(50) NOT NULL,
    execution_mode VARCHAR(10) NOT NULL CHECK (execution_mode IN ('LIVE', 'OFFLINE')),
    last_run_id UUID NOT NULL REFERENCES control.pipeline_runs(run_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sgs_code, reference_date)
);

CREATE INDEX IF NOT EXISTS idx_silver_sgs_date_desc
    ON silver.indicators (sgs_code, reference_date DESC);

-- -----------------------------------------------------------------------------
-- 4. GOLD: Consolidacao mensal com semantica economica e status de periodo
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.monthly_indicators (
    sgs_code INTEGER NOT NULL,
    reference_month DATE NOT NULL,
    indicator_name VARCHAR(100) NOT NULL,
    unit VARCHAR(40) NOT NULL,
    periodicity VARCHAR(20) NOT NULL CHECK (periodicity IN ('DIARIA', 'MENSAL')),
    aggregation_method VARCHAR(40) NOT NULL,
    period_status VARCHAR(20) NOT NULL CHECK (period_status IN ('COMPLETE', 'PARTIAL', 'UNCONFIRMED')),
    is_partial_month BOOLEAN NOT NULL DEFAULT FALSE,
    consolidated_value NUMERIC(18, 6) NOT NULL,
    avg_value NUMERIC(18, 6) NULL,
    min_value NUMERIC(18, 6) NULL,
    max_value NUMERIC(18, 6) NULL,
    mom_variation_abs NUMERIC(18, 6) NULL,
    mom_variation_pct NUMERIC(18, 6) NULL,
    observations_count INTEGER NOT NULL CHECK (observations_count >= 1),
    last_reference_date DATE NOT NULL,
    source_name VARCHAR(50) NOT NULL,
    execution_mode VARCHAR(10) NOT NULL CHECK (execution_mode IN ('LIVE', 'OFFLINE', 'MIXED')),
    last_run_id UUID NOT NULL REFERENCES control.pipeline_runs(run_id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sgs_code, reference_month)
);

CREATE INDEX IF NOT EXISTS idx_gold_monthly_sgs_month_desc
    ON gold.monthly_indicators (sgs_code, reference_month DESC);

-- -----------------------------------------------------------------------------
-- 5. GOLD: Ultimo valor conhecido por indicador (KPIs)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.latest_indicators (
    sgs_code INTEGER PRIMARY KEY,
    indicator_name VARCHAR(100) NOT NULL,
    reference_date DATE NOT NULL,
    latest_value NUMERIC(18, 6) NOT NULL,
    previous_reference_date DATE NULL,
    previous_value NUMERIC(18, 6) NULL,
    delta_abs NUMERIC(18, 6) NULL,
    delta_pct NUMERIC(18, 6) NULL,
    unit VARCHAR(30) NOT NULL,
    periodicity VARCHAR(20) NOT NULL CHECK (periodicity IN ('DIARIA', 'MENSAL')),
    source_name VARCHAR(50) NOT NULL,
    execution_mode VARCHAR(10) NOT NULL CHECK (execution_mode IN ('LIVE', 'OFFLINE')),
    last_run_id UUID NOT NULL REFERENCES control.pipeline_runs(run_id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

