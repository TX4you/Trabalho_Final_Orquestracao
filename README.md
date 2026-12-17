# BrasilData

**Orquestração de Pipeline de Indicadores Econômicos Brasileiros utilizando Prefect e Arquitetura Medalhão**

Trabalho Final (modalidade individual) — Disciplina **Orquestração de Workflows**.

---

## 1. Apresentação

O acompanhamento de indicadores macroeconômicos brasileiros — como juros, inflação e câmbio — frequentemente envolve coletas manuais fragmentadas, séries com periodicidades distintas e agregações estatisticamente incorretas (como somar taxas diárias ou misturar unidades diferentes).

O **BrasilData** resolve esse problema por meio de um pipeline automatizado, idempotente, resiliente e totalmente dockerizado, estruturado na **Arquitetura Medalhão (Bronze → Silver → Gold)** e orquestrado com **Prefect 3 (self-hosted)**.

### Indicadores Econômicos Monitorados (BCB SGS)

| Código SGS | Indicador | Unidade Original | Periodicidade |
|---:|---|---|---|
| `432` | Meta Selic | `% a.a.` | Diária |
| `433` | IPCA mensal | `% a.m.` | Mensal |
| `1` | Dólar PTAX venda | `R$/USD` | Diária (dias úteis) |
| `12` | CDI diário | `% a.d.` | Diária (dias úteis) |
| `189` | IGP-M mensal | `% a.m.` | Mensal |

---

## 2. Arquitetura

```mermaid
flowchart LR
    API["API Publica BCB SGS (LIVE)"] --> RUNNER
    OFFLINE["Amostra Real JSON (OFFLINE)"] --> RUNNER

    subgraph DOCKER["Docker Compose (4 Servicos)"]
        PREFECT["prefect-server (UI e API :4200)"]
        RUNNER["pipeline-runner (Prefect 3 flow.serve)"]
        DASH["dashboard (Streamlit + Plotly :8501)"]

        subgraph PG["postgres (PostgreSQL 16 + Volume Persistente)"]
            DB_PREF["DB: prefect"]
            subgraph DB_DATA["DB: brasildata"]
                BRONZE["bronze.raw_indicators"]
                SILVER["silver.indicators"]
                GOLD["gold.monthly_indicators e gold.latest_indicators"]
                CTRL["control.pipeline_runs"]
            end
        end
    end

    RUNNER <-->|"Orquestracao, Logs e Agenda"| PREFECT
    PREFECT <-->|"asyncpg"| DB_PREF
    RUNNER -->|"1. Ingestao Bruta"| BRONZE
    BRONZE -->|"2. Validacao e UPSERT"| SILVER
    SILVER -->|"3. Consolidacao Semantica"| GOLD
    RUNNER -->|"Auditoria"| CTRL
    GOLD -->|"KPIs e Mensal"| DASH
    SILVER -->|"Serie Historica"| DASH
    CTRL -->|"Status e Historico"| DASH
```

### Responsabilidades das Camadas (PostgreSQL — banco `brasildata`)

- **Bronze (`bronze.raw_indicators`):** armazena integralmente o payload JSON bruto recebido, data e valor originais em texto, hash SHA-256, origem, modo de execução (`LIVE`/`OFFLINE`) e timestamps de primeira e última observação (`ingested_at` e `last_seen_at`).
- **Silver (`silver.indicators`):** normaliza datas (`DD/MM/AAAA` → `DATE`) e valores em precisão exata (`NUMERIC(18, 6)` via `Decimal`), valida domínio econômico por indicador, deduplica e aplica `UPSERT` transacional por `(sgs_code, reference_date)`.
- **Gold (`gold.monthly_indicators` e `gold.latest_indicators`):** consolida métricas mensais respeitando a semântica econômica de cada série, sinaliza períodos completos/parciais/não confirmados e disponibiliza o último valor conhecido com variações aplicáveis.
- **Control (`control.pipeline_runs`):** audita cada execução (`run_id` correlacionado ao `flow_run_id` do Prefect), modo, janela, status (`RUNNING`/`SUCCESS`/`FAILED`), duração, contagens por camada e eventuais mensagens de erro.

### Serviços Docker Compose (4 containers)

1. **`postgres` (`postgres:16.6-alpine`):** instância única persistida no volume `postgres_data`, hospedando os bancos `brasildata` (pipeline) e `prefect` (metadados do Prefect Server). Porta `5432` não exposta no host por padrão.
2. **`prefect-server`:** servidor e interface web do Prefect 3 (`http://localhost:4200`), persistindo metadados em PostgreSQL via `asyncpg`.
3. **`pipeline-runner`:** executa `python -m brasildata.flows.medallion_flow`, inicializa o DDL idempotente, realiza a carga inicial condicional (`RUN_ON_STARTUP=true`) e mantém `flow.serve()` ativo com agendamento diário.
4. **`dashboard`:** aplicação Streamlit + Plotly de página única (`http://localhost:8501`) que consulta exclusivamente o PostgreSQL.

---

## 3. Tecnologias e Decisões Técnicas

| Tecnologia | Versão | Papel no Projeto |
|---|---|---|
| Python | `3.12-slim` | Linguagem base |
| Prefect | `3.2.15` | Orquestração, agendamento, controle de concorrência e observabilidade |
| PostgreSQL | `16.6-alpine` | Persistência Medalhão e metadados do Prefect Server |
| SQLAlchemy + `psycopg` / `asyncpg` | `2.0.38` / `3.2.6` / `0.30.0` | Acesso SQL parametrizado, transações e driver assíncrono do Prefect |
| Pandas | `2.2.3` | Manipulação tabular e leitura analítica no dashboard |
| Requests | `2.32.3` | Cliente HTTP resiliente para API BCB SGS |
| Streamlit + Plotly | `1.43.2` / `6.0.0` | Dashboard analítico interativo de página única |
| Docker Compose | v2 | Empacotamento e inicialização padronizada |

**Por que Prefect 3 em vez de Apache Airflow?**  
Para um projeto individual dockerizado com foco em profundidade técnica e baixo consumo de recursos, o Prefect 3 oferece orquestração Python nativa (`@flow`/`@task`), menor footprint de memória e inicialização simplificada via `flow.serve()`, eliminando a necessidade de múltiplos componentes pesados (scheduler, webserver, worker, triggerer e broker) e mantendo UI completa de observabilidade.

**Por que MLflow não foi utilizado?**  
O BrasilData é um pipeline de engenharia de dados (Arquitetura Medalhão sobre séries macroeconômicas), não envolvendo treinamento ou versionamento de modelos de Machine Learning. Conforme o enunciado, o MLflow é opcional e não se aplica ao domínio escolhido.

---

## 4. Fonte de Dados

- **Fonte:** API pública **SGS (Sistema Gerenciador de Séries Temporais)** do Banco Central do Brasil.
- **Endpoint:** `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=DD/MM/AAAA&dataFinal=DD/MM/AAAA`
- **Autenticação:** API pública sem cadastro, token ou API Key.
- **Janela histórica:** configurável via `LOOKBACK_MONTHS` (padrão `12` meses), iniciando sempre no 1º dia do mês para evitar truncamento artificial do primeiro mês, com limite máximo de 120 meses / 3.650 dias.
- **Limitações:** trata-se de API pública externa sujeita a instabilidades temporárias, manutenção ou limitação de taxa (HTTP 429), sem garantia contratual de disponibilidade contínua.
- **Proteção HTTP:** timeouts explícitos de conexão (`10s`) e leitura (`30s`), retry em nível único com backoff exponencial, respeito a `Retry-After` (teto de `60s`) e pausa cortês (`0.5s`) entre séries.

---

## 5. Execução Rápida

Pré-requisitos: **Docker Engine** e **Docker Compose v2** instalados.

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
```

*(Opcional para homologação prévia da API antes de subir os serviços: consulte a seção [11. Testes e Homologação](#11-testes-e-homologação).)*

### Endereços no Host

- **Prefect UI:** `http://localhost:4200`
- **BrasilData Dashboard:** `http://localhost:8501`

### Carga Inicial e Agendamento

- **`RUN_ON_STARTUP=true`:** na primeira inicialização (quando não existe execução `SUCCESS` no modo configurado), o `pipeline-runner` executa automaticamente o flow `brasildata-medallion` de forma observável no Prefect para popular o banco e o dashboard. Em reinicializações seguintes, execuções redundantes são evitadas.
- **Agendamento diário:** o deployment `brasildata-daily` é registrado automaticamente via `flow.serve()` com cron `0 19 * * *` no fuso `America/Sao_Paulo` e limite de concorrência `1`.

---

## 6. Execução Manual pela Interface Prefect

1. Acesse `http://localhost:4200`.
2. No menu lateral, clique em **Deployments** e selecione **`brasildata-daily`** (associado ao flow `brasildata-medallion`).
3. Clique em **Run** → **Quick run** (para usar os parâmetros padrão) ou **Custom run** para informar:
   - `execution_mode`: `"LIVE"` ou `"OFFLINE"`
   - `lookback_months`: inteiro entre `1` e `120` (padrão `12`)
4. Acompanhe o grafo de execução das 5 tasks (`start-pipeline-run` → `ingest-bronze` → `process-silver` → `consolidate-gold` → `finish-pipeline-run`) e os logs em tempo real na aba **Logs**.
5. No dashboard (`http://localhost:8501`), clique em **Atualizar dados** para visualizar imediatamente a nova execução.

---

## 7. Idempotência e Controle de Revisões

- **Chaves únicas e Hash SHA-256:** a Bronze utiliza `UNIQUE (sgs_code, raw_date, payload_hash, execution_mode)` com `payload_hash = SHA256(sgs_code|raw_date|raw_value)`. Reexecuções dos mesmos dados não criam duplicidades (`bronze_rows_inserted = 0`).
- **Revisões A → B → A:** em vez de depender apenas da primeira inserção (`ingested_at`), cada reobservação atualiza `last_seen_at`, `last_seen_run_id` e `seen_count`. Assim, se o BCB revisar um valor de `A` para `B` e depois retornar a `A`, o sistema seleciona `A` como versão vigente sem duplicar linhas.
- **UPSERT transacional:** Silver (`PK (sgs_code, reference_date)`) e Gold (`PK (sgs_code, reference_month)` e `PK (sgs_code)`) operam em transações atômicas idempotentes.
- **Prioridade `LIVE` sobre `OFFLINE`:** garantida na seleção Bronze → Silver e na cláusula `WHERE` do UPSERT da Silver; amostras `OFFLINE` nunca sobrescrevem registros `LIVE`.
- **Histórico de execuções vs. dados econômicos:** cada execução cria um novo registro auditável em `control.pipeline_runs`, enquanto as tabelas econômicas (`bronze`, `silver`, `gold`) mantêm a cardinalidade estável sem duplicidades.

### Como Comprovar a Idempotência

1. Dispare o deployment `brasildata-daily` duas vezes consecutivas pela UI do Prefect com os mesmos parâmetros.
2. Observe na 2ª execução (UI Prefect ou seção 4 do dashboard) que `bronze_rows_inserted = 0` e `silver_rows_inserted = 0`.
3. Opcionalmente, confirme as contagens no PostgreSQL:

```bash
docker compose exec postgres psql -U brasildata -d brasildata -c \
  "SELECT 'bronze' AS camada, COUNT(*) FROM bronze.raw_indicators
   UNION ALL SELECT 'silver', COUNT(*) FROM silver.indicators
   UNION ALL SELECT 'gold_monthly', COUNT(*) FROM gold.monthly_indicators
   UNION ALL SELECT 'gold_latest', COUNT(*) FROM gold.latest_indicators;"
```

---

## 8. Resiliência

- **Retry HTTP em nível único:** implementado em `BcbSgsClient` (`BCB_HTTP_MAX_RETRIES=3`, backoff exponencial e respeito a `Retry-After` limitado a `60s`) para `Timeout`, `ConnectionError`, HTTP `429` e `5xx`. A task Prefect `ingest-bronze` utiliza `retries=0` para evitar multiplicação de tentativas, recebendo os logs estruturados de cada tentativa diretamente na UI do Prefect.
- **Falhas definitivas:** HTTP `401`/`403` (erro de autenticação), demais `4xx` e JSON malformado falham imediatamente sem desperdício de retries.
- **Validação de qualidade por indicador:** rejeita datas inválidas/futuras, valores nulos/não numéricos, indicadores desconhecidos e Dólar `<= 0`; aceita valores negativos para IPCA e IGP-M (deflação); nunca converte ausência de publicação em `0`. Falha explicitamente se uma série obrigatória tiver 100% dos registros rejeitados ou nenhum dado válido em janela histórica (`>= 60` dias).
- **Recuperação após falhas:** cada camada opera em transação própria; exceções registram `FAILED` em `control.pipeline_runs` e propagam falha ao Prefect. *(Observação: a execução prática de testes de resiliência ocorrerá na etapa de homologação em QA.)*

---

## 9. Regras Econômicas (Camada Gold)

| Código | Indicador | Regra Mensal (`gold.monthly_indicators`) | Unidade Mensal | Variação Mensal |
|---:|---|---|---|---|
| `432` | Meta Selic | Último valor vigente no mês (`END_OF_MONTH`) + média/mín/máx informativos | `% a.a.` | Pontos percentuais (`p.p.`) |
| `433` | IPCA mensal | Valor oficial publicado no mês (`MONTHLY_VALUE`) | `% a.m.` | Pontos percentuais (`p.p.`) |
| `1` | Dólar PTAX venda | Fechamento do mês (`END_OF_MONTH`), média, mínimo e máximo | `R$/USD` | Absoluta (`R$`) e percentual (`%`) |
| `12` | CDI diário | Composição composta em `Decimal`: $\left(\prod (1 + r_t/100) - 1\right) \times 100$ (`COMPOUNDED_MONTHLY`) | `% no mês (composto)` ou `% no mês (parcial)` | Pontos percentuais (`p.p.`) apenas entre meses `COMPLETE` |
| `189` | IGP-M mensal | Valor oficial publicado no mês (`MONTHLY_VALUE`) | `% a.m.` | Pontos percentuais (`p.p.`) |

- **Meses parciais (`PARTIAL`):** meses em andamento (ou primeiro mês truncado) de séries diárias são marcados explicitamente; o CDI em mês parcial usa `COMPOUNDED_MTD_PARTIAL` e não é exibido como resultado mensal definitivo nem comparado contra mês completo.
- **Cobertura não confirmada (`UNCONFIRMED`):** meses encerrados de séries diárias com lacunas relevantes (> 7 dias internos, > 6 dias nas bordas ou abaixo do piso de dias úteis nominais) são marcados como `UNCONFIRMED`. *Limitação:* sem calendário externo de feriados, ausências pontuais de 1–2 dias não são distinguíveis de feriados.
- **Meses consecutivos:** variações mensais só são calculadas entre meses imediatamente consecutivos e comparáveis.
- **Proveniência `MIXED`:** se um mês combinar registros `LIVE` e `OFFLINE`, sua origem é identificada como `MIXED`.

---

## 10. Modo OFFLINE (Contingência Explícita)

O modo `OFFLINE` permite executar todo o pipeline (Bronze → Silver → Gold) a partir de uma **amostra histórica real** previamente coletada da API BCB SGS, útil em cenários de indisponibilidade externa:

- **Arquivos esperados:** `data/offline/bcb_sgs_sample.json` e `data/offline/manifest.json` (com fonte, data de coleta, janela, códigos SGS, contagens e hash **SHA-256**).
- **Integridade:** se a amostra ou o manifesto estiverem ausentes, incompletos ou com SHA-256 divergente, a execução falha explicitamente (`OfflineSampleError`).
- **Sem fallback silencioso:** o modo padrão é `LIVE`; uma falha da API não aciona `OFFLINE` automaticamente.
- **Transparência:** o dashboard exibe banner diferenciando o modo da última execução da origem efetiva dos dados (`LIVE`, `OFFLINE` ou `MIXED`), sem apresentar dados históricos como tempo real.
- **Status atual da amostra:** *pendente de coleta real em ambiente QA* via `scripts/diagnose_bcb_sgs.py --save-offline`.

---

## 11. Testes e Homologação

### Diagnóstico da API e Coleta OFFLINE Antes de Subir os Serviços

```bash
docker compose build
docker compose run --rm --no-deps pipeline-runner python scripts/diagnose_bcb_sgs.py --save-offline
```

*(Os arquivos coletados são persistidos no host em `./data/offline/` via bind-mount.)*

### Scripts de Homologação Simplificada (QA)

```bash
bash scripts/qa-setup.sh
bash scripts/qa-validate.sh
```

### Testes Unitários Dentro do Container

```bash
docker compose exec pipeline-runner python -m unittest discover -s tests -v
```

---

## 12. Encerramento e Solução de Problemas

- **Parar preservando dados no PostgreSQL:**
  ```bash
  docker compose down
  ```
- **Reiniciar serviços:**
  ```bash
  docker compose up -d
  ```
- **Remover containers e volumes (apaga todos os dados — ação destrutiva explícita):**
  ```bash
  docker compose down -v
  ```
- **Problemas comuns:**
  - *Dashboard exibe aviso de tabelas em inicialização:* aguarde o `pipeline-runner` concluir a inicialização do DDL e clique em **Atualizar dados**.
  - *Porta `4200` ou `8501` ocupada:* ajuste `PREFECT_PORT` ou `STREAMLIT_PORT` no arquivo `.env`.
  - *Erro no modo `OFFLINE`:* confirme que a amostra real foi coletada em `data/offline/` com manifesto e SHA-256 íntegros.

---

## 13. Pitch em Vídeo

- **Roteiro planejado (7 minutos):** [docs/ROTEIRO_PITCH.md](docs/ROTEIRO_PITCH.md)
- **Link do vídeo:** `[PENDENTE — inserir link após gravação e homologação em QA]`

