-- Inicializacao idempotente do banco dedicado aos metadados do Prefect Server.
-- O banco principal 'brasildata' e criado automaticamente via POSTGRES_DB.
SELECT 'CREATE DATABASE prefect'
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'prefect'
)\gexec

