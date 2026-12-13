# Curadoria, eventos do pipeline e métricas por tenant (Cosmos) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Renomear "enrichment" para "curation", persistir no Postgres todo resultado de execução do pipeline, gerar métricas diárias por tenant com dbt orquestrado pelo Cosmos, adicionar pgAdmin e documentar o pipeline para agentes de IA.

**Architecture:** Migrações SQL idempotentes em `infra/postgres/migrations/` (aplicadas no init e por `make db-migrate`). Lógica nova no plugin `rag_pipeline` (sem importar `airflow`), DAGs só fazem fiação. Projeto dbt em `airflow/dbt/rag_metrics/` executado pela DAG `rag_tenant_metrics` (`DbtDag`, `ExecutionMode.LOCAL`, dbt num venv isolado na imagem).

**Tech Stack:** Airflow 3.4.1 (`airflow.sdk`), astronomer-cosmos, dbt-core + dbt-postgres, PostgreSQL 16 + pgvector, psycopg2, pytest, Ruff 0.8.6, Docker Compose, pgAdmin 4.

**Spec:** `docs/superpowers/specs/2026-12-13-curation-cosmos-tenant-metrics-design.md`

## Global Constraints

- Regras do `CLAUDE.md` valem integralmente: SQL parametrizado; todo SQL do pipeline com `tenant_id` explícito além do `set_config`; lógica no plugin sem `import airflow`; DAGs importam de `airflow.sdk` (exceção permitida e documentada só para o que o SDK não exporta, ex. timetables, e para `cosmos`); portas só em `127.0.0.1`; versões fixas (`==` em `airflow/requirements.txt`); `make ci` verde; Conventional Commits com escopo; nunca commitar `api/src/vtx_rag_api.egg-info`.
- Ambiente: Windows sem `make`/docker nativos. Rode alvos do Makefile e `docker compose` via `wsl -e sh -lc "cd /mnt/c/<caminho da worktree> && ..."`. Lint e testes locais: `.venv\Scripts\python.exe -m ruff ...` / `-m pytest`.
- Nomes: DAG `rag_document_ingestion` (arquivo `rag_document_ingestion_dag.py`), DAG `rag_document_curation` (`rag_document_curation_dag.py`), `rag_agent_memory_pruning` (arquivo `rag_agent_memory_pruning_dag.py`), DAG `rag_tenant_metrics` (`rag_tenant_metrics_dag.py`).
- Módulo `rag_pipeline/curation.py`: `CurationAgents`, `merge_curation`; item mesclado usa a chave `"curation"` (antes `"enrichment"`). Demais funções mantêm o nome.
- Config: `CURATION_MODEL` (default `gpt-4o-mini`), `CURATION_MAX_CHARS` (default `12000`); campos `PipelineConfig.curation_model`, `curation_max_chars`. Sem fallback para `ENRICHMENT_*`.
- Assets: `INDEXED_DOCUMENTS_ASSET = "rag_indexed_documents"` (existente), `CURATED_DOCUMENTS_ASSET = "rag_curated_documents"` (novo), ambos em `rag_pipeline/config.py`.
- Chave JSON persistida: `documents.metadata->'curation'`.
- Tabelas de eventos append-only, sem FK para `documents`, RLS `ENABLE` + `FORCE` nas que têm `tenant_id`, sem grant para `vtx_app`.
- Roles: `vtx_dbt` (LOGIN, BYPASSRLS, SELECT nas sources, USAGE+CREATE em `analytics`, senha `VTX_DBT_PASSWORD`); `vtx_bi` (LOGIN, NOBYPASSRLS, só USAGE+SELECT em `analytics` com default privileges, senha `VTX_BI_PASSWORD`). Nenhuma senha nova fixa em arquivo versionado.
- Dia das métricas = data UTC. Métricas diárias às 04:00 UTC além dos Assets.
- Cosmos: versão estável mais recente se compatível com Airflow 3.4.1; senão versão de desenvolvimento fixada (`==<alfa/rc>` ou `git+...@<sha>`), nunca branch flutuante, com motivo registrado no README e no CLAUDE.md. Não baixar o Airflow, não abandonar o Cosmos.

## Review Focus

1. `publish_reviewed`/`publish` reexecutados por retry depois de já gravarem: a decisão não duplica (upsert por `run_id, document_id`). Teste na Task 3.
2. HITL expirado (saída vazia, `None` ou só defaults): vira `decision="discarded"` e `decision_source` `timeout` ou `unknown`, nunca `operator`. Teste na Task 4.
3. Migrações aplicadas duas vezes na mesma base: sem erro, sem linha duplicada de backfill, chave `enrichment` não reaparece. Verificação nas Tasks 1, 3 e 5.
4. `vtx_bi` tentando ler `public.documents`: permissão negada; lendo `analytics.*`: ok. Verificação na Task 5 e checagem E2E na Task 9.
5. Falha da DAG de métricas não altera estado das DAGs de ingestão/curadoria (DAG separada, sem dependência reversa). Teste estrutural na Task 7.

---

### Task 1: Mecanismo de migrações e migração da chave `enrichment` → `curation`

**Files:**
- Create: `infra/postgres/migrations/001_rename_enrichment_to_curation.sql`
- Create: `infra/postgres/04-apply-migrations.sh`
- Modify: `Makefile` (alvo `db-migrate`, incluído em `.PHONY` e `help`)

**Interfaces:**
- Produces: convenção `infra/postgres/migrations/NNN_<nome>.sql`, aplicados em ordem lexical; variáveis psql `-v vtx_dbt_password=... -v vtx_bi_password=...` disponíveis a todos os scripts (Task 5 usa). `make db-migrate` roda `psql -v ON_ERROR_STOP=1` para cada arquivo dentro do container `postgres` com `POSTGRES_USER`/`POSTGRES_DB`.

- [ ] **Step 1:** Escreva `001`: `UPDATE documents SET metadata = (metadata - 'enrichment') || jsonb_build_object('curation', metadata->'enrichment') WHERE metadata ? 'enrichment';` Idempotente por construção.
- [ ] **Step 2:** Escreva `04-apply-migrations.sh` (`#!/bin/sh`, `set -eu`): para cada `/docker-entrypoint-initdb.d/migrations/*.sql` em ordem, `psql -v ON_ERROR_STOP=1 -v vtx_dbt_password="$VTX_DBT_PASSWORD" -v vtx_bi_password="$VTX_BI_PASSWORD" --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f "$f"`. Arquivo com LF (adicione `*.sh text eol=lf` ao `.gitattributes` se não existir regra equivalente).
- [ ] **Step 3:** Alvo `db-migrate` no Makefile que executa a mesma iteração via `docker compose exec -T postgres sh -c '...'`, lendo as senhas do `.env`. Até a Task 5 as variáveis podem ser vazias; os scripts 001/002 não as usam.
- [ ] **Step 4: Verifique** na stack em execução: `make db-migrate` duas vezes; `SELECT count(*) FROM documents WHERE metadata ? 'enrichment'` → `0`; `... ? 'curation'` → igual à contagem anterior de `enrichment`.
- [ ] **Step 5: Commit** `feat(postgres): add idempotent migrations and move enrichment key to curation`

### Task 2: Renomeação funcional (curation, ids de DAG, config)

**Files:**
- Rename: `airflow/plugins/rag_pipeline/enrichment.py` → `curation.py`; `airflow/tests/test_enrichment.py` → `test_curation.py`; `airflow/dags/rag_enrichment_dag.py` → `rag_document_curation_dag.py`; `airflow/dags/rag_ingestion_dag.py` → `rag_document_ingestion_dag.py`; `airflow/dags/agent_memory_pruning_dag.py` → `rag_agent_memory_pruning_dag.py` (use `git mv`)
- Modify: `airflow/plugins/rag_pipeline/config.py`, `repository.py`; `airflow/tests/test_pipeline_units.py`; `api/src/infrastructure/config.py` (`airflow_dag_id` default), `.env.example`, `docker-compose.yml`, `Makefile`, `scripts/test_e2e_stack.py`, `README.md`, `CLAUDE.md`

**Interfaces:**
- Produces: `CurationAgents(api_key, model, max_chars=12000, client=None)`; `merge_curation(doc, summary, topics, review, model_label) -> {"tenant_id", "doc_id", "needs_review", "curation": {...}}`; `VectorRepository.save_curation(tenant_id, doc_id, curation: dict) -> bool` gravando `jsonb_build_object('curation', %s::jsonb)`; `PipelineConfig.curation_model`, `.curation_max_chars`; DAG ids `rag_document_ingestion`, `rag_document_curation`.

- [ ] **Step 1:** Atualize os testes primeiro: imports de `rag_pipeline.curation`, `CurationAgents`, `merge_curation`, asserts em `out["curation"]`; teste de repositório renomeado para `test_save_curation_merges_jsonb_scoped_by_tenant` com assert de `'curation'` no SQL; `_trigger_rule` parametrizado com os nomes novos de arquivo. Rode `pytest airflow/tests` → FAIL (import).
- [ ] **Step 2:** Faça os `git mv` e renomeações de código/config; DAGs ajustam `dag_id`, imports e `PipelineConfig` (`CURATION_MODEL`, `CURATION_MAX_CHARS`). `api` default `airflow_dag_id = "rag_document_ingestion"`; E2E, Makefile (`dag-ingest`, `airflow dags trigger`) e compose usam os ids novos.
- [ ] **Step 3:** `git grep -n -i enrichment` só pode restar em `docs/superpowers/` (histórico) e no texto da migração 001. README ganha nota de upgrade: variáveis renomeadas, ids novos, `airflow dags delete rag_minio_pgvector_ingestion` / `rag_document_enrichment` opcionais.
- [ ] **Step 4: Verifique:** ruff limpo; `pytest` api e airflow verdes; `make dags-sync` sem import errors e `airflow dags list` mostrando os ids novos.
- [ ] **Step 5: Commit** `refactor!: rename enrichment to curation and give DAGs functional ids`

### Task 3: Tabelas de eventos, backfill e escrita no repositório

**Files:**
- Create: `infra/postgres/migrations/002_pipeline_event_tables.sql`
- Modify: `airflow/plugins/rag_pipeline/repository.py`, `airflow/plugins/rag_pipeline/maintenance.py`
- Test: `airflow/tests/test_pipeline_units.py`

**Interfaces:**
- Produces:
  - `VectorRepository.record_ingestion_event(run_id: str, tenant_id: str, source_uri: str, content_hash: str, status: str, document_id: str | None, chunk_count: int) -> None` (upsert em `(run_id, tenant_id, source_uri)`).
  - `VectorRepository.record_curation_decision(decision: dict) -> None` com chaves `run_id, tenant_id, document_id, route, decision, decision_source, contains_pii, confidence, agent_error, review_requested_at, decided_at, model`; `ON CONFLICT (run_id, document_id) DO UPDATE` de todas as colunas não-chave.
  - `CheckpointPruner.record_run(run_id: str, stats: dict, vacuumed: bool) -> None` em `memory_pruning_runs`.

- [ ] **Step 1: DDL** em `002`: `ingestion_events` (`id BIGSERIAL PK`, `run_id TEXT NOT NULL`, `tenant_id TEXT NOT NULL`, `source_uri TEXT NOT NULL`, `content_hash CHAR(64) NOT NULL`, `document_id UUID`, `status TEXT NOT NULL CHECK (status IN ('indexed','skipped','empty'))`, `chunk_count INT NOT NULL DEFAULT 0`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`, `UNIQUE (run_id, tenant_id, source_uri)`); `curation_decisions` (`PRIMARY KEY (run_id, document_id)`, `route CHECK IN ('automatic','human_review','not_curated')`, `decision CHECK IN ('published','discarded','skipped_no_text')`, `decision_source CHECK IN ('policy','operator','timeout','unknown')`, `contains_pii BOOLEAN`, `confidence DOUBLE PRECISION`, `agent_error BOOLEAN NOT NULL DEFAULT false`, `review_requested_at TIMESTAMPTZ`, `decided_at TIMESTAMPTZ NOT NULL`, `model TEXT`); `memory_pruning_runs` (`run_id TEXT PRIMARY KEY`, colunas de `PruningStats.to_dict()`, `dry_run BOOLEAN`, `vacuumed BOOLEAN`, `created_at TIMESTAMPTZ DEFAULT NOW()`). Índices em `(tenant_id, created_at)` e `(tenant_id, decided_at)`. RLS `ENABLE`+`FORCE` e policy `tenant_id = current_setting('app.current_tenant', true)` nas duas primeiras, com `CREATE POLICY` protegido por `DO $$ ... IF NOT EXISTS (pg_policies) ... $$`. Todos `IF NOT EXISTS`.
- [ ] **Step 2: Backfill** no mesmo arquivo, conforme o spec: uma linha `indexed` por documento existente (`run_id='backfill'`, `chunk_count` contado, `created_at=documents.created_at`) e uma `published` por documento com `metadata ? 'curation'` (`decision_source='unknown'`, `route='human_review'` se `contains_pii`, `confidence < 0.6` ou `notes` contém `falha do agente`, senão `automatic`; `decided_at=documents.updated_at`; `model` da chave). `ON CONFLICT DO NOTHING`.
- [ ] **Step 3: Testes (falham):** com `_FakeCursor`: `test_record_ingestion_event_sets_tenant_then_upserts` (1º SQL é `set_config` com o tenant; 2º contém `INSERT INTO ingestion_events` e `ON CONFLICT (run_id, tenant_id, source_uri)`; params trazem `tenant_id`); `test_record_curation_decision_is_idempotent_upsert` (SQL contém `ON CONFLICT (run_id, document_id) DO UPDATE`; params na ordem das colunas); `test_record_pruning_run_inserts_stats` (fake connect do `CheckpointPruner`, `INSERT INTO memory_pruning_runs`, `ON CONFLICT (run_id) DO NOTHING`).
- [ ] **Step 4:** Implemente os três métodos (SQL parametrizado; os dois primeiros via `_transaction(tenant_id)`). Testes verdes.
- [ ] **Step 5: Verifique:** `make db-migrate` duas vezes; contagens de backfill iguais nas duas rodadas; `\d curation_decisions` sem FK.
- [ ] **Step 6: Commit** `feat(pipeline): persist ingestion, curation and pruning events with backfill`

### Task 4: Gravar eventos nas DAGs e emitir `rag_curated_documents`

**Files:**
- Modify: `airflow/plugins/rag_pipeline/curation.py`, `airflow/plugins/rag_pipeline/config.py`, as três DAGs renomeadas na Task 2
- Test: `airflow/tests/test_curation.py`, `airflow/tests/test_pipeline_units.py`

**Interfaces:**
- Consumes: métodos da Task 3.
- Produces:
  - `build_decision(item: dict, run_id: str, route: str, decision: str, decision_source: str, decided_at: str, review_requested_at: str | None = None) -> dict` (lê `item["curation"]["review"]` e `item["curation"]["model"]`).
  - `build_not_curated_decision(doc: dict, run_id: str, decided_at: str) -> dict` (`route="not_curated"`, `decision="skipped_no_text"`, `decision_source="policy"`, campos de revisão nulos, `agent_error=False`).
  - `hitl_decision_source(hitl_output: dict | None) -> str` → `"operator"`, `"timeout"` ou `"unknown"`.
  - `CURATED_DOCUMENTS_ASSET` em config.

- [ ] **Step 1: Investigue** a saída real do `HITLOperator` no 3.4.1 (`airflow/providers/standard/operators/hitl.py` e o trigger HITL no container `airflow-scheduler`): quais chaves indicam resposta humana (ex. usuário respondente) e se o timeout é distinguível. Registre o achado num comentário de uma linha em `hitl_decision_source`.
- [ ] **Step 2: Testes (falham):** `test_build_decision_maps_review_fields` (item com `contains_pii=True, confidence=0.4, notes="falha do agente: X"` → `agent_error is True`, `contains_pii is True`, `route`/`decision`/`decision_source` repassados); `test_build_not_curated_decision`; `test_hitl_decision_source` parametrizado: `None` e `{}` → nunca `"operator"`; saída com o marcador de resposta humana encontrado no Step 1 → `"operator"`; saída de timeout → `"timeout"` (ou `"unknown"` se indistinguível, documentado).
- [ ] **Step 3:** Implemente as funções. Fiação nas DAGs:
  - Ingestão: `ingest_document` chama `record_ingestion_event` nos três retornos (`indexed`, `skipped`, `empty`) com `run_id` do contexto.
  - Curadoria: `keep_with_text` grava `build_not_curated_decision` para cada descartado; `review_items` adiciona `review_requested_at` (UTC ISO) a cada item; `publish` grava `route="automatic", decision="published", decision_source="policy"` e tem `outlets=[CURATED_DOCUMENTS]`; `publish_reviewed` grava `route="human_review"`, `decision` `published`/`discarded`, `decision_source=hitl_decision_source(decision)` (publicação sempre `operator`), `review_requested_at` do item, e também `outlets=[CURATED_DOCUMENTS]`. Gravar a decisão antes de `_save` não é necessário; ordem: `_save` (se publicar) e depois `record_curation_decision`.
  - Pruning: nova task `record_pruning_run(stats, vacuum_result)` após `vacuum_tables`, `trigger_rule` default.
- [ ] **Step 4:** Teste estrutural (AST, padrão `_trigger_rule`): `publish` e `publish_reviewed` declaram `outlets` com `CURATED_DOCUMENTS`. Todos verdes.
- [ ] **Step 5: Verifique:** `make dags-sync` sem erros; dispare a ingestão de um tenant e a curadoria por backfill de `conf` na stack (com chave real se disponível; sem chave, confirme ao menos `ingestion_events` populado pela ingestão até o ponto de falha de embedding e registre no relatório o que não pôde rodar).
- [ ] **Step 6: Commit** `feat(curation): record decisions per document and emit rag_curated_documents`

### Task 5: Schema `analytics`, roles e segredos

**Files:**
- Create: `infra/postgres/migrations/003_analytics_schema_and_roles.sql`
- Modify: `.env.example`, `Makefile` (alvo `env`), `docker-compose.yml` (environment do `postgres` e do `x-airflow-common`)

**Interfaces:**
- Produces: schema `analytics` (owner `vtx_dbt`); roles `vtx_dbt`, `vtx_bi` com senhas de `:'vtx_dbt_password'`/`:'vtx_bi_password'`; env `VTX_DBT_PASSWORD`, `VTX_BI_PASSWORD`, `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD`, `PGADMIN_PORT=5050` no `.env.example`.

- [ ] **Step 1:** `003`: cria roles se não existem e sempre `ALTER ROLE ... PASSWORD :'var'` (permite rotação via `db-migrate`); falha com mensagem clara se a variável vier vazia (`\if` sobre `:{?var}` e comprimento). Grants conforme Global Constraints, incluindo `ALTER DEFAULT PRIVILEGES FOR ROLE vtx_dbt IN SCHEMA analytics GRANT SELECT ON TABLES TO vtx_bi`. `vtx_bi` sem `USAGE` em `public`... revogue `CREATE`/`USAGE` de `PUBLIC` em `public` apenas se não quebrar `vtx_app` (que tem grant explícito); senão, garanta só que `vtx_bi` não tem `SELECT` em tabelas de `public` e registre a decisão.
- [ ] **Step 2:** `make env` gera `VTX_DBT_PASSWORD`, `VTX_BI_PASSWORD`, `PGADMIN_DEFAULT_PASSWORD` com `openssl rand -hex 24` (mesmo padrão fail-fast do JWT). Compose: `postgres` recebe `VTX_DBT_PASSWORD: ${VTX_DBT_PASSWORD:?...}` e `VTX_BI_PASSWORD`; `x-airflow-common` recebe `VTX_DBT_PASSWORD`. README: `.env` antigo precisa dessas chaves.
- [ ] **Step 3: Verifique** na stack: `make db-migrate` duas vezes; `psql -U vtx_bi -c "SELECT 1 FROM public.documents"` → permission denied; `psql -U vtx_bi -c "SELECT 1"` dentro de `analytics` ok; `vtx_dbt` lê `documents` sem `set_config` (BYPASSRLS).
- [ ] **Step 4: Commit** `feat(postgres): add analytics schema with dbt writer and read-only BI roles`

### Task 6: Projeto dbt `rag_metrics` e job de CI

**Files:**
- Create: `airflow/dbt/rag_metrics/dbt_project.yml`, `profiles.yml`, `models/sources.yml`, `models/staging/stg_ingestion_events.sql`, `stg_curation_decisions.sql`, `stg_documents.sql`, `models/marts/tenant_document_metrics_daily.sql`, `tenant_curation_metrics_daily.sql`, `tenant_review_metrics_daily.sql`, `models/marts/schema.yml`
- Modify: `.github/workflows/ci.yml` (job `dbt-parse`), `.gitignore` (`airflow/dbt/rag_metrics/target/`, `logs/`, `dbt_packages/`)

**Interfaces:**
- Consumes: tabelas da Task 3, schema/role da Task 5.
- Produces: marts em `analytics` com colunas: `tenant_id`, `metric_date` (date UTC) e as métricas do spec seção 4 (nomes snake_case em inglês, ex. `documents_indexed`, `duplicates_skipped`, `empty_files`, `chunks_created`, `documents_total`, `chunks_total`; `documents_curated`, `published_automatic`, `sent_to_review`, `with_pii`, `agent_errors`, `confidence_avg`, `confidence_p50`, `confidence_p90`; `reviews_requested`, `reviews_approved`, `reviews_discarded_by_operator`, `reviews_expired`, `review_minutes_avg`, `review_minutes_p90`). Profile `rag_metrics`, target `airflow`, `host/port/user/password/dbname` por `env_var` (`RAG_DB_HOST` default `postgres`, `RAG_DB_PORT` `5432`, `RAG_DB_NAME`=`POSTGRES_DB`, user `vtx_dbt`, `VTX_DBT_PASSWORD`), schema `analytics`.

- [ ] **Step 1:** Staging como views, marts como tabelas; `generate_schema_name` macro para não prefixar o schema (`analytics` literal). `documents_total`/`chunks_total` acumulados por janela sobre o dia. Nenhuma coluna de texto de documento.
- [ ] **Step 2:** `schema.yml`: `not_null` em `tenant_id`/`metric_date`; `dbt_utils` não é dependência, então unicidade composta via teste genérico próprio em `tests/generic/unique_combination.sql` ou teste singular; `accepted_values` em `stg_ingestion_events.status`, `stg_curation_decisions.route`, `.decision`, `.decision_source` com os valores da Task 3.
- [ ] **Step 3:** CI: job `dbt-parse` (Python 3.11, `pip install dbt-core==<pin> dbt-postgres==<pin>`, `dbt parse --project-dir airflow/dbt/rag_metrics --profiles-dir airflow/dbt/rag_metrics` com env fictício). Os mesmos pins da Task 7.
- [ ] **Step 4: Verifique:** `dbt parse` local num venv de rascunho; `dbt build` contra a stack (host `127.0.0.1`, porta `POSTGRES_PORT`) com `vtx_dbt` → modelos e testes passam; linhas para `tenant_alpha` e `tenant_beta`.
- [ ] **Step 5: Commit** `feat(dbt): add rag_metrics project with daily tenant metrics and tests`

### Task 7: Cosmos na imagem e DAG `rag_tenant_metrics`

**Files:**
- Modify: `airflow/Dockerfile`, `airflow/requirements.txt`, `docker-compose.yml` (volume `./airflow/dbt:/opt/airflow/dbt`, env `RAG_DB_*`), `CLAUDE.md`/`README.md` (versão do Cosmos e motivo se for de desenvolvimento)
- Create: `airflow/dags/rag_tenant_metrics_dag.py`
- Test: `airflow/tests/test_pipeline_units.py` (estrutural AST)

**Interfaces:**
- Consumes: projeto dbt (Task 6), Assets `rag_indexed_documents` e `rag_curated_documents` (Task 4).

- [ ] **Step 1: Resolva versões:** tente a estável mais recente de `astronomer-cosmos` com `pip install --dry-run` contra as constraints 3.4.1 no container; se falhar ou a DAG não carregar no 3.4.1, aplique o fallback de desenvolvimento fixado (Global Constraints). Pins de `dbt-core`/`dbt-postgres` compatíveis entre si.
- [ ] **Step 2:** Dockerfile: `RUN python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==<pin> dbt-postgres==<pin>`; cosmos em `requirements.txt`.
- [ ] **Step 3: Teste estrutural (falha):** `test_tenant_metrics_dag_runs_dbt_locally_from_isolated_venv`: AST de `rag_tenant_metrics_dag.py` contém `ExecutionMode.LOCAL`, `dbt_executable_path` igual a `"/opt/dbt-venv/bin/dbt"`, `max_active_runs=1`, `catchup=False` e referências a `INDEXED_DOCUMENTS_ASSET` e `CURATED_DOCUMENTS_ASSET`; nenhuma das DAGs de ingestão/curadoria referencia `rag_tenant_metrics`.
- [ ] **Step 4:** DAG: `DbtDag(dag_id="rag_tenant_metrics", project_config=ProjectConfig("/opt/airflow/dbt/rag_metrics"), profile_config=ProfileConfig(profile_name="rag_metrics", target_name="airflow", profiles_yml_filepath=...), execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL, dbt_executable_path="/opt/dbt-venv/bin/dbt"), schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 4 * * *", timezone="UTC"), assets=(Asset(INDEXED) | Asset(CURATED))), start_date=2026-01-01 UTC, catchup=False, max_active_runs=1, tags=["rag","dbt","metrics","vtx"])`. Use `airflow.sdk` para `Asset`; timetables do módulo onde o 3.4.1 as expõe (documente a exceção no CLAUDE.md).
- [ ] **Step 5: Verifique:** `make build`, `make up`, `make dags-sync` sem import errors; a DAG mostra uma task por modelo/teste; trigger manual termina `success`; `analytics.*` populado.
- [ ] **Step 6: Commit** `feat(airflow): orchestrate tenant metrics with Cosmos DbtDag`

### Task 8: pgAdmin

**Files:**
- Create: `infra/pgadmin/servers.json`
- Modify: `docker-compose.yml` (serviço `pgadmin`, volume `pgadmin_data`), `README.md`

- [ ] **Step 1:** Serviço `pgadmin` com `dpage/pgadmin4:<tag fixa>`, `ports: "127.0.0.1:${PGADMIN_PORT:-5050}:80"`, env `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD: ${PGADMIN_DEFAULT_PASSWORD:?...}`, `PGADMIN_CONFIG_SERVER_MODE: "True"`, monta `servers.json` em `/pgadmin4/servers.json:ro`, `depends_on: postgres (healthy)`.
- [ ] **Step 2:** `servers.json`: um servidor "VTX RAG (BI)" → host `postgres`, porta 5432, `MaintenanceDB` `vtx_rag`, `Username` `vtx_bi`, `SSLMode` `prefer`, sem senha salva.
- [ ] **Step 3: Verifique:** `docker compose config` passa; `docker compose up -d pgadmin`; `curl -fsS http://127.0.0.1:5050/misc/ping` → `PING`. README: acesso, usuário de BI, cadastro manual para admin.
- [ ] **Step 4: Commit** `feat(compose): add pgAdmin preconfigured with read-only BI role`

### Task 9: Documento de arquitetura, CLAUDE.md, README e E2E

**Files:**
- Create: `docs/architecture/pipeline.md`
- Modify: `CLAUDE.md`, `README.md`, `AGENTS.md` (aponta também para o doc), `scripts/test_e2e_stack.py`

- [ ] **Step 1:** `pipeline.md` com as seções do spec 1 (visão geral com mermaid; cada DAG: gatilho, parâmetros, tasks, trigger rules, retries; contratos: Assets, `conf`, tabelas e colunas, chave `metadata->'curation'`; invariantes; pontos de extensão: novo agente de curadoria, novo modelo dbt com teste, nova tabela de evento com migração; seção "Cosmos e dbt"). Fatos conferidos contra o código.
- [ ] **Step 2:** `CLAUDE.md`: fluxos detalhados substituídos por resumo de uma linha cada e ponteiro para `pipeline.md`; novas regras (migrações em `infra/postgres/migrations` + `make db-migrate`; roles `vtx_dbt`/`vtx_bi`; Cosmos/dbt; exceção de import de timetables/cosmos; tabelas append-only sem FK). README: visão de produto, ordem de upgrade (`.env` → `make build` → `make db-migrate` → `make up` → `make dags-sync`), pgAdmin, métricas, contagens de testes atualizadas.
- [ ] **Step 3:** E2E: ids novos; checagem 9: dispara `rag_tenant_metrics`, espera `success`, `analytics.tenant_document_metrics_daily` tem linhas para `tenant_alpha` e `tenant_beta`, `vtx_bi` lê `analytics` e recebe erro ao ler `public.documents`. Senha do `vtx_bi` lida do `.env`. Mensagem final "ALL 9 E2E CHECKS PASSED!".
- [ ] **Step 4: Verifique:** ruff, pytest das duas suítes, `dbt parse`; E2E se houver `OPENAI_API_KEY` real (senão registre que não rodou).
- [ ] **Step 5: Commit** `docs(architecture): document pipeline for agents and update guides`
