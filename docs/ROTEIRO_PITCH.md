# BrasilData — Roteiro do Pitch em Vídeo (~7 minutos)

**Projeto:** BrasilData — Orquestração de Pipeline de Indicadores Econômicos Brasileiros utilizando Prefect e Arquitetura Medalhão  
**Duração alvo:** 7 minutos (enquadrado na faixa obrigatória de 5 a 10 minutos do enunciado)  
**Formato:** Gravação de tela com narração direta e demonstração funcional do ambiente rodando em QA.

---

## Checklist de Evidências a Obter em QA Antes da Gravação

- [ ] `bash scripts/qa-setup.sh` executado com sucesso (5 séries BCB SGS validadas e amostra OFFLINE coletada).
- [ ] `bash scripts/qa-validate.sh` encerrado com `RESULTADO FINAL: PASS`.
- [ ] Interface Prefect (`http://localhost:4200`) aberta mostrando o deployment `brasildata-daily` e ao menos uma execução `Completed`.
- [ ] Dashboard BrasilData (`http://localhost:8501`) aberto e populado com os 5 indicadores.
- [ ] Terminal limpo posicionado na raiz `Trabalho_Final/` para exibir `docker compose ps` e consultas de idempotência.

---

## Roteiro Detalhado por Bloco

### 1. Apresentação e Problema (`00:00 – 00:45`)
- **Tela:** `README.md` aberto no GitHub/editor exibindo o título e a tabela dos 5 indicadores SGS.
- **Narração sugerida:**
  > "Olá! Meu nome é [Seu Nome] e apresento o **BrasilData**, meu trabalho individual para a disciplina de Orquestração de Workflows. O projeto resolve um problema recorrente no monitoramento macroeconômico: coletar, validar e consolidar indicadores oficiais do Banco Central — Meta Selic, IPCA, Dólar PTAX, CDI diário e IGP-M — que possuem periodicidades e regras econômicas distintas, evitando coletas manuais, duplicidades e agregações estatisticamente incorretas."

### 2. Arquitetura e Decisões Técnicas (`00:45 – 01:45`)
- **Tela:** Diagrama Mermaid no `README.md` (seção Arquitetura) e breve passagem pela estrutura `src/brasildata/`.
- **Narração sugerida:**
  > "A arquitetura segue o padrão **Medalhão (Bronze → Silver → Gold)** acrescido de uma camada de auditoria (**Control**) em PostgreSQL 16. A Bronze preserva o payload bruto com hash SHA-256; a Silver normaliza datas e valores em `Decimal`, valida regras de domínio por série e aplica UPSERT; a Gold consolida métricas mensais com semântica econômica correta — como composição composta do CDI diário e diferenciação explícita entre meses completos e parciais. Escolhi **Prefect 3** em vez de Airflow pela leveza operacional em projeto individual, código Python nativo e deployment simplificado via `flow.serve()`. Não utilizei MLflow porque o projeto é um pipeline de engenharia de dados, não de treinamento de modelos."

### 3. Docker Compose e Serviços (`01:45 – 03:00`)
- **Tela:** `docker-compose.yml` no editor e terminal executando `docker compose ps`.
- **Comandos a mostrar:**
  ```bash
  cp .env.example .env
  docker compose up --build -d
  docker compose ps
  ```
- **Narração sugerida:**
  > "Todo o ambiente sobe com um único comando `docker compose up --build -d` e apenas **quatro serviços**: `postgres` — uma instância única com os bancos `brasildata` e `prefect`, com volume persistente e sem expor a porta 5432 no host por padrão —, `prefect-server` na porta 4200, `pipeline-runner` executando o flow e o agendamento diário, e `dashboard` em Streamlit na porta 8501. Todos possuem healthchecks e dependências ordenadas para garantir inicialização confiável."

### 4. Prefect: Agendamento, Execução e Logs (`03:00 – 04:30`)
- **Tela:** Navegador em `http://localhost:4200` (Deployments → `brasildata-daily` → Quick Run → Flow Run → Tasks e Logs).
- **Ações na tela:**
  1. Mostrar o deployment `brasildata-daily` com cron `0 19 * * *` (`America/Sao_Paulo`) e limite de concorrência `1`.
  2. Disparar uma execução manual (*Quick Run*) pela UI.
  3. Mostrar as 5 tasks independentes (`start-pipeline-run` → `ingest-bronze` → `process-silver` → `consolidate-gold` → `finish-pipeline-run`) e os logs estruturados das requisições HTTP.
- **Narração sugerida:**
  > "Na interface do Prefect vemos o deployment `brasildata-daily` registrado automaticamente via `flow.serve()`, agendado diariamente às 19h no horário de São Paulo e com concorrência limitada a uma execução por vez. Vou disparar uma execução manual agora. Podemos acompanhar cada uma das cinco tasks desacopladas e os logs estruturados integrados ao Prefect, incluindo cada tentativa HTTP com código SGS e quantidade de registros."

### 5. Dashboard e Indicadores (`04:30 – 05:30`)
- **Tela:** Navegador em `http://localhost:8501`.
- **Ações na tela:**
  1. Clicar em **Atualizar dados**.
  2. Mostrar o banner de proveniência (`LIVE`), os 5 cards principais (destacando CDI em `% a.d.`), o gráfico Plotly interativo filtrando um indicador e período, a tabela de consolidação mensal (com destaque de mês `PARTIAL`) e a seção de status/histórico das execuções.
- **Narração sugerida:**
  > "O dashboard Streamlit consome exclusivamente o PostgreSQL, sem consultar a API externa. No topo, temos o banner de proveniência e os cinco indicadores principais com unidade e data de referência. Abaixo, o gráfico interativo Plotly garante que nunca misturamos unidades no mesmo eixo. Na consolidação mensal, meses em andamento aparecem destacados como `PARTIAL` e o CDI composto só é comparado entre meses completos. Por fim, o painel operacional exibe o histórico das execuções vindo de `control.pipeline_runs`."

### 6. Idempotência e Resiliência (`05:30 – 06:30`)
- **Tela:** Comparação da 2ª execução no painel de status do dashboard / UI Prefect + terminal executando consulta de contagens no PostgreSQL.
- **Comando a mostrar:**
  ```bash
  docker compose exec postgres psql -U brasildata -d brasildata -c \
    "SELECT 'bronze' AS camada, COUNT(*) FROM bronze.raw_indicators
     UNION ALL SELECT 'silver', COUNT(*) FROM silver.indicators
     UNION ALL SELECT 'gold_monthly', COUNT(*) FROM gold.monthly_indicators
     UNION ALL SELECT 'gold_latest', COUNT(*) FROM gold.latest_indicators;"
  ```
- **Narração sugerida:**
  > "Para comprovar a idempotência real, observe a execução que acabamos de disparar sobre a mesma janela: na Bronze, `bronze_rows_inserted` foi zero porque a chave única com hash SHA-256 impediu duplicidades — e, caso o Banco Central revise um valor de A para B e depois volte para A, o campo `last_seen_at` seleciona corretamente a versão vigente. Na resiliência, o cliente HTTP aplica timeout, backoff exponencial e `Retry-After` em nível único, sem duplicar tentativas no Prefect, e contamos ainda com modo `OFFLINE` explícito validado por manifesto SHA-256, sem fallback silencioso e sem sobrescrever dados `LIVE`."

### 7. Conclusão (`06:30 – 07:00`)
- **Tela:** `README.md` / Dashboard final.
- **Narração sugerida:**
  > "Com isso, o BrasilData entrega um pipeline completo, modular, observável, idempotente e reproduzível com `docker compose up --build`, totalmente documentado no `README.md` do repositório. Obrigado pela atenção!"

