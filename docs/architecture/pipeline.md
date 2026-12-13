# Pipeline offline: arquitetura para agentes

Referência factual do plano offline (Airflow 3.4.1 + dbt via Cosmos). Leia antes de alterar DAGs, o plugin `rag_pipeline`, migrações ou o projeto dbt. Regras gerais do repositório estão em `CLAUDE.md`.

## Visão geral

```mermaid
flowchart LR
    MINIO[("MinIO raw-documents<br/>&lt;tenant_id&gt;/&lt;arquivo&gt;")]
    API["API FastAPI<br/>POST /v1/ingestion/trigger"]
    ING["rag_document_ingestion<br/>manual / REST"]
    CUR["rag_document_curation<br/>Asset rag_indexed_documents"]
    HITL{{"human_review<br/>HITLOperator 24h"}}
    MET["rag_tenant_metrics<br/>DbtDag (Cosmos)<br/>04:00 UTC ou Assets"]
    PRUNE["rag_agent_memory_pruning<br/>03:00 UTC"]
    PUB[("public<br/>documents, document_chunks<br/>ingestion_events, curation_decisions<br/>memory_pruning_runs")]
    MEM[("agent_memory<br/>checkpoints")]
    AN[("analytics<br/>stg_* (views), tenant_*_daily (tabelas)")]
    BI["pgAdmin / BI<br/>role vtx_bi"]

    API --> ING
    MINIO --> ING
    ING -->|"documents, chunks, ingestion_events"| PUB
    ING -.->|"Asset rag_indexed_documents"| CUR
    CUR --> HITL
    CUR -->|"metadata->'curation', curation_decisions"| PUB
    CUR -.->|"Asset rag_curated_documents"| MET
    ING -.->|"Asset rag_indexed_documents"| MET
    PUB -->|"vtx_dbt (BYPASSRLS, só leitura)"| MET
    MET --> AN
    AN --> BI
    PRUNE --> MEM
    PRUNE -->|"memory_pruning_runs"| PUB
```

Arquivos: DAGs em `airflow/dags/`, lógica em `airflow/plugins/rag_pipeline/` (`chunking.py`, `config.py`, `curation.py`, `embeddings.py`, `maintenance.py`, `repository.py`, `storage.py`), dbt em `airflow/dbt/rag_metrics/`, DDL em `infra/postgres/` e `infra/postgres/migrations/`. Configuração do pipeline só por `PipelineConfig.from_env()` (`rag_pipeline/config.py`). As constantes `INDEXED_DOCUMENTS_ASSET = "rag_indexed_documents"` e `CURATED_DOCUMENTS_ASSET = "rag_curated_documents"` também vivem lá.

O compose define `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"`. Curadoria e métricas sobrescrevem com `is_paused_upon_creation=False`; ingestão e pruning nascem pausadas (`make dag-ingest` e o E2E despausam).

## DAGs

### `rag_document_ingestion` (`rag_document_ingestion_dag.py`)

- Gatilho: `schedule=None`. Disparo manual (`make dag-ingest TENANT=...`) ou pela API (`POST /v1/ingestion/trigger` → `AirflowRestClient.trigger_ingestion`: `POST /auth/token` + `POST /api/v2/dags/rag_document_ingestion/dagRuns` com `{"logical_date": null, "conf": {"tenant_id": ...}}`; o id vem de `AIRFLOW_DAG_ID`, default `rag_document_ingestion` em `api/src/infrastructure/config.py`).
- Parâmetro: `tenant_id` (string, default `"all"`): prefixo no bucket ou todos.
- `max_active_runs=1`, `catchup=False`. Retries: 3, `retry_delay` 15s, backoff exponencial, teto 5 min.
- Tasks:
  1. `discover_documents`: `MinIOStorage.list_documents` lista `raw-documents/<tenant_id>/<arquivo>` com extensão `.pdf`, `.txt` ou `.md`.
  2. `ingest_document.expand(doc=...)` (`max_active_tis_per_dag=4`): baixa, calcula SHA-256; se `(tenant_id, content_hash)` já existe grava evento `skipped`; se não há texto extraível grava `empty`; senão `chunk_document` (800/120 chars), `BatchEmbedder` (lotes de 64), `VectorRepository.upsert_document` (DELETE por `source_uri` + INSERT em uma transação) e evento `indexed`. Falha ao gravar o evento `indexed` só gera log (o documento já foi commitado; um retry viraria `skipped` e perderia o Asset).
  3. `summarize_run` (`trigger_rule="all_done_min_one_success"`, `outlets=[rag_indexed_documents]`): grava `build_indexed_event(results)` no `extra` do Asset e loga totais.

### `rag_document_curation` (`rag_document_curation_dag.py`)

- Gatilho: `schedule=[Asset("rag_indexed_documents")]`, ou disparo manual com `conf` (backfill).
- `max_active_runs=1`, `catchup=False`, `is_paused_upon_creation=False`. Retries: 2, `retry_delay` 15s, backoff exponencial, teto 5 min.
- Tasks, em ordem:
  1. `collect_documents`: com eventos de Asset usa `flatten_asset_extras`; sem eventos (run manual) usa `documents_from_conf(dag_run.conf)`. Deduplica por `(tenant_id, doc_id)`.
  2. `load_text.expand` (máx. 4): `fetch_document_text` concatena `document_chunks.content` por `chunk_index`, cortado em `CURATION_MAX_CHARS` (default 12000).
  3. `keep_with_text` (`all_done_min_one_success`): documento sem texto vira decisão `not_curated` / `skipped_no_text` e sai do fluxo.
  4. `summarize`, `classify`, `review` (`.expand`, máx. 4 cada): `CurationAgents` (modelo `CURATION_MODEL`, default `gpt-4o-mini`) via `run_agent`. Até a última tentativa o erro sobe (retry); na última vira o fallback (`SUMMARY_FALLBACK`, `TOPICS_FALLBACK`, `REVIEW_FALLBACK`) com chave `error`. `review` aplica regex de e-mail/CPF como piso de `contains_pii`.
  5. `merge.expand(parts=present.zip(summaries, topics, reviews))` (`all_success`, de propósito): `merge_curation` normaliza (resumo até 280 chars, até 5 tópicos, confiança em `[0, 1]`) e marca `needs_review` se PII, confiança < 0.6 ou erro de agente.
  6. `auto_items` e `review_items` (`all_done_min_one_success`): `partition_by_review`. `review_items` adiciona `review_requested_at` (UTC, ISO).
  7. `publish.expand` (rota automática, `outlets=[rag_curated_documents]`): `save_curation` + decisão `automatic` / `published` / `policy`.
  8. `build_requests.expand` → `human_review` (`HITLOperator`, opções `Publicar`/`Descartar`, default `Descartar`, `response_timeout` 24h) → `publish_reviewed.expand(pair=flagged.zip(human_review.output))` (`outlets=[rag_curated_documents]`): grava a curadoria só se `Publicar`, e sempre grava a decisão `human_review`.
- Aprovação: UI (Required Actions) ou `PATCH /api/v2/dags/rag_document_curation/dagRuns/{run_id}/taskInstances/human_review/{map_index}/hitlDetails` com `{"chosen_options": ["Publicar"], "params_input": {}}`.
- `max_active_runs=1` com um HITL pendente (até 24h) atrasa as próximas runs de todos os tenants.

### `rag_agent_memory_pruning` (`rag_agent_memory_pruning_dag.py`)

- Gatilho: cron `0 3 * * *` (UTC). Nasce pausada.
- Parâmetros: `retention_days` (30, `>= 0`), `keep_last_n` (10, `>= 1`), `dry_run` (false), `run_vacuum` (true).
- `max_active_runs=1`, `catchup=False`. Retries: 2, `retry_delay` 2 min.
- Tasks: `verify_checkpoint_tables` (`@task.short_circuit`; sem tabelas em `agent_memory`, pula todo o resto, inclusive o registro) → `ensure_pruning_index` (função `agent_memory.extract_checkpoint_ts` + `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_vtx_checkpoints_thread_ns_ts_desc`, autocommit) → `prune_checkpoints` (TTL + compactação `keep_last_n` + blobs órfãos em uma transação; `dry_run` faz rollback) → `vacuum_tables` (`VACUUM (ANALYZE)` em autocommit só se deletou algo e não é dry-run) → `record_pruning_run` (linha em `memory_pruning_runs`, `ON CONFLICT (run_id) DO NOTHING`).

### `rag_tenant_metrics` (`rag_tenant_metrics_dag.py`)

- `DbtDag` do Cosmos. Gatilho: `AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 4 * * *", timezone="UTC"), assets=(rag_indexed_documents | rag_curated_documents))`: diário às 04:00 UTC ou a cada evento de qualquer um dos dois Assets.
- `max_active_runs=1` (eventos acumulados viram uma run), `catchup=False`, `is_paused_upon_creation=False`. Retries: 1.
- Tasks geradas pelo Cosmos a partir do projeto: modelo com teste vira grupo `<modelo>.run` + `<modelo>.test`; modelo sem teste vira `<modelo>_run` (hoje `stg_documents_run`). Ordem segue o `ref()` do dbt (staging antes de marts).
- Desacoplada: nenhuma DAG de ingestão ou curadoria a referencia; falha aqui não muda o estado delas.

## Contratos

### Assets

| Asset | Emissor | `extra` | Consumidores |
|---|---|---|---|
| `rag_indexed_documents` | `summarize_run` (uma vez por run de ingestão em que ele executa) | `{"documents": [{"tenant_id": "...", "doc_id": "<uuid>"}]}`, só itens `indexed` (`build_indexed_event`); lista pode vir vazia | `rag_document_curation`, `rag_tenant_metrics` |
| `rag_curated_documents` | `publish` e `publish_reviewed`, uma vez por task instance mapeada concluída com sucesso | sem payload | `rag_tenant_metrics` |

Mudar o payload de `rag_indexed_documents` exige mudar juntos `build_indexed_event`, `flatten_asset_extras` e `documents_from_conf`.

### `dag_run.conf`

- Ingestão: `{"tenant_id": "<tenant>" | "all"}`.
- Curadoria (backfill manual, mesmo formato do Asset): `airflow dags trigger rag_document_curation --conf '{"documents": [{"tenant_id": "...", "doc_id": "..."}]}'`. Quem dispara escolhe tenant e documentos: restrinja a operadores.
- Pruning: `{"retention_days": 30, "keep_last_n": 2, "dry_run": false, "run_vacuum": true}` (`make dag-prune`).

### Tabelas em `public` (banco `POSTGRES_DB`, default `vtx_rag`)

| Tabela | Chave / unicidade | Colunas | Escrita |
|---|---|---|---|
| `documents` | `id` UUID; `UNIQUE (tenant_id, content_hash)` | `tenant_id`, `source_uri`, `filename`, `content_hash`, `status`, `metadata` JSONB, `created_at`, `updated_at` | `upsert_document`, `save_curation` |
| `document_chunks` | `id` UUID; FK `document_id` `ON DELETE CASCADE` | `tenant_id`, `chunk_index`, `content`, `metadata` (`filename`, `page`, `char_start`), `embedding vector(1536)`, `tsv` gerado | `upsert_document` |
| `ingestion_events` | `id` BIGSERIAL; `UNIQUE (run_id, tenant_id, source_uri)` (upsert em retry) | `run_id`, `tenant_id`, `source_uri`, `content_hash`, `document_id` (nulo em `skipped`/`empty`), `status` (`indexed`, `skipped`, `empty`), `chunk_count`, `created_at` | `record_ingestion_event` |
| `curation_decisions` | `PRIMARY KEY (run_id, document_id)` (upsert em retry) | `tenant_id`, `route` (`automatic`, `human_review`, `not_curated`), `decision` (`published`, `discarded`, `skipped_no_text`), `decision_source` (`policy`, `operator`, `timeout`, `unknown`), `contains_pii`, `confidence`, `agent_error`, `review_requested_at`, `decided_at`, `model` | `record_curation_decision` |
| `memory_pruning_runs` | `run_id` PK | `dry_run`, `expired_threads_checkpoints`, `compacted_checkpoints`, `deleted_writes`, `deleted_blobs`, `total_deleted`, `vacuumed`, `created_at` | `CheckpointPruner.record_run` |

Regras de `curation_decisions`:

- `decision_source`: `policy` na rota automática e em `not_curated`; `operator` quando o HITL traz `Publicar`, ou `Descartar` com `responded_by_user` preenchido; `timeout` para `Descartar` sem `responded_by_user` (default aplicado no prazo); `unknown` quando a saída do HITL vem sem `chosen_options` (`hitl_decision_source`).
- Sem linha: arquivo/índice que falha todas as tentativas antes de gravar, e documento apagado entre a curadoria e a gravação (`build_published_decision`/`build_reviewed_decision` retornam `None`).
- `review_requested_at` só na rota humana; `decided_at` é o horário de quem grava.

### Backfill das migrações

`002_pipeline_event_tables.sql` popula o histórico a partir do estado atual, idempotente (`ON CONFLICT DO NOTHING`):

- `ingestion_events`: uma linha `indexed` por documento existente, `run_id = 'backfill'`, `created_at = documents.created_at`.
- `curation_decisions`: uma linha `published` por documento com `metadata ? 'curation'`, `run_id = 'backfill'`, `decision_source = 'unknown'`, `review_requested_at` nulo, `decided_at = documents.updated_at`, `route = 'human_review'` se a revisão indicava PII, confiança < 0.6 ou `falha do agente` nas notas, senão `automatic`.
- As linhas de backfill entram nos marts como eventos históricos nas datas acima. Os marts não expõem `run_id`, então o BI não as distingue de eventos reais; filtre por `run_id <> 'backfill'` nas sources se precisar.
- Descartes anteriores ao upgrade não deixaram rastro e não são recuperáveis.

### `documents.metadata`

- Ingestão: `{"bucket", "key", "embedding_model"}`.
- Curadoria (`save_curation`, `metadata || jsonb_build_object('curation', ...)`): `metadata->'curation' = {"summary": str (<= 280), "topics": [str] (<= 5), "review": {"contains_pii": bool, "confidence": float [0,1], "notes": str}, "model": str}`. Erros de agente entram em `notes` como `falha do agente: ...`.
- `001_rename_enrichment_to_curation.sql` move a chave antiga `enrichment` para `curation` onde ela existir. Nenhum código grava `enrichment`.

### Schema `analytics` (dono `vtx_dbt`)

| Relação | Tipo | Grão | Colunas |
|---|---|---|---|
| `stg_ingestion_events` | view | evento | `run_id`, `tenant_id`, `document_id`, `status`, `chunk_count`, `created_at`, `event_date` |
| `stg_curation_decisions` | view | decisão | colunas de `curation_decisions` + `decided_date`, `review_requested_date` |
| `stg_documents` | view | documento | `document_id`, `tenant_id`, `status`, `created_at`, `created_date`, `chunk_count` (via `count(*)`) |
| `tenant_document_metrics_daily` | tabela | `tenant_id`, `metric_date` | `documents_indexed`, `duplicates_skipped` (conta linhas `skipped`: tentativas de reprocesso), `empty_files`, `chunks_created`, `documents_total` e `chunks_total` (acumulado dos documentos hoje em `documents`, por data de criação) |
| `tenant_curation_metrics_daily` | tabela | `tenant_id`, `metric_date` (dia de `decided_at`) | `documents_curated` (exclui `not_curated`), `published_automatic`, `sent_to_review`, `with_pii`, `agent_errors`, `confidence_avg`, `confidence_p50`, `confidence_p90` |
| `tenant_review_metrics_daily` | tabela | `tenant_id`, `metric_date` (dia de `review_requested_at`, ou `decided_at` se nulo) | `reviews_requested`, `reviews_approved`, `reviews_discarded_by_operator`, `reviews_expired`, `review_minutes_avg`, `review_minutes_p90` |

Dia é sempre a data em UTC. `reviews_expired` conta descartes `timeout`; `reviews_discarded_by_operator` conta descartes `operator`. Decisões com `decision_source = 'unknown'` (backfill, ou HITL sem `chosen_options`) entram em `reviews_requested` mas em nenhum dos dois.

## Invariantes

- O Airflow conecta como `POSTGRES_USER` (superusuário, ignora RLS). Todo SQL do plugin usa `VectorRepository._transaction(tenant_id)` (`set_config('app.current_tenant', %s, true)` primeiro) **e** mantém `tenant_id` explícito no `WHERE`/`VALUES`.
- `documents`, `document_chunks`, `ingestion_events` e `curation_decisions` têm RLS `ENABLE` + `FORCE` com policy por `app.current_tenant`. `memory_pruning_runs` é global (sem `tenant_id`, sem RLS).
- Tabelas de eventos são histórico append-only sem FK para `documents`: `upsert_document` recria o documento (novo `id`) e um `CASCADE` apagaria o histórico. `document_id` é referência lógica. `vtx_app` não recebe grant nelas.
- Roles (`003_analytics_schema_and_roles.sql`): `vtx_dbt` (LOGIN, BYPASSRLS, `SELECT` em `documents`, `document_chunks`, `ingestion_events`, `curation_decisions`, `memory_pruning_runs`; dono de `analytics`); `vtx_bi` (LOGIN, NOBYPASSRLS, só `USAGE` + `SELECT` em `analytics`, com `ALTER DEFAULT PRIVILEGES FOR ROLE vtx_dbt` para tabelas futuras). Senhas `VTX_DBT_PASSWORD`/`VTX_BI_PASSWORD` do `.env`, reaplicadas a cada `make db-migrate`. Rotacionar por `make db-migrate` muda a senha no banco, mas os containers do Airflow mantêm o `VTX_DBT_PASSWORD` antigo até `make up` recriá-los, e os usuários do pgAdmin informam a nova senha do BI.
- Exposição conhecida: as views `analytics.stg_*` rodam com os direitos do dono `vtx_dbt` (BYPASSRLS). Logo `vtx_bi` lê, de todos os tenants, identificadores por documento, status, `contains_pii`, confiança e modelo (nunca texto). Comportamento mantido de propósito; trate `vtx_bi` como acesso de operador, não de tenant.
- Nada sinalizado (PII, confiança < 0.6 ou erro de agente) é gravado em `metadata->'curation'` sem `Publicar` de um humano. Resposta ausente, vazia ou expirada vale `Descartar`.
- Falha parcial: reduces sobre tasks mapeadas (`summarize_run`, `keep_with_text`, `auto_items`, `review_items`) usam `all_done_min_one_success`; índices falhos chegam ausentes e, sem nenhum sucesso, o reduce vira `upstream_failed` (não emite Asset vazio). Nunca use `all_done` puro nem afrouxe `merge` (o `zip` desalinharia documentos). A run fica `success` com índices falhos: olhe as task instances e os logs `agente ... falhou`.
- Texto do documento (até `CURATION_MAX_CHARS`) e corpo do HITL trafegam por XCom e HITL details no banco de metadados do Airflow. Não amplie. O HITL não define `assigned_users`.
- Nenhum modelo dbt lê `document_chunks.content` nem `documents.metadata`; `analytics` só tem agregados e identificadores.
- Falha em `rag_tenant_metrics` não afeta ingestão nem curadoria.

## Pontos de extensão

### Novo agente de curadoria

1. Em `rag_pipeline/curation.py`: modelo Pydantic de saída, prompt, método em `CurationAgents` usando `_ask`, e constante `<X>_FALLBACK`. Sem `import airflow`.
2. Inclua o resultado em `merge_curation` (e em `needs_review` se ele puder sinalizar). Se o campo deve ir ao HITL, acrescente em `build_review_request`.
3. Na DAG: task `@task(max_active_tis_per_dag=4)` que chama `_run(doc, "<nome>", lambda: ..., <X>_FALLBACK)`, mapeada sobre `present` e somada ao `present.zip(...)` do `merge`. Não chame o agente fora de `run_agent`: um índice falho derrubaria o `merge` de todos os tenants.
4. Testes em `airflow/tests/test_curation.py` com cliente falso injetado por `client=`.
5. Se o agente gera um fato que vira métrica, ele entra em `curation_decisions` (nova coluna via migração, `build_decision`, `record_curation_decision`, staging e mart).

### Nova tabela de evento

1. Migração nova `infra/postgres/migrations/00N_<nome>.sql`, idempotente (`IF NOT EXISTS`, `ON CONFLICT`, blocos `DO` checando `pg_policies`): `04-apply-migrations.sh` reaplica todos os arquivos, em ordem lexical, a cada execução.
2. Com `tenant_id`: RLS `ENABLE` + `FORCE` e policy por `app.current_tenant`. Sem FK para `documents`. Sem grant para `vtx_app`. `GRANT SELECT ... TO vtx_dbt` se o dbt for ler.
3. Escrita no plugin (`repository.py` ou `maintenance.py`), SQL parametrizado com `tenant_id` explícito, chave única que torne o retry idempotente. Teste com fake `connect_fn`.
4. Aplique com `make db-migrate` (stack no ar) ou volume novo. Rode o E2E.

### Novo modelo dbt

1. SQL em `airflow/dbt/rag_metrics/models/staging/` (view) ou `models/marts/` (tabela); ambos caem em `analytics` pelo macro `generate_schema_name`. Tabela nova de `public` precisa entrar em `models/sources.yml` e receber `GRANT SELECT` para `vtx_dbt` numa migração.
2. Testes em `models/marts/schema.yml`: `not_null` em `tenant_id` e `metric_date`, `unique_combination` em `[tenant_id, metric_date]` para marts diários, `accepted_values` para enums. Dia sempre em UTC (`(<ts> at time zone 'UTC')::date`).
3. Nunca selecione texto de documento (`content`, `metadata`, resumo).
4. Valide com `dbt parse` (job `dbt-parse` do CI) e `make dags-sync`: o Cosmos gera as tasks na análise da DAG.

### Consumidor de Asset

- `rag_indexed_documents`: leia `extra["documents"]` via `flatten_asset_extras` (deduplica eventos acumulados).
- `rag_curated_documents`: emitido uma vez por task instance mapeada de `publish`/`publish_reviewed`. Não assuma um evento por run nem payload; consulte `curation_decisions` para saber o que foi decidido.

## Cosmos e dbt

- Versões: `astronomer-cosmos==1.16.0` (estável, compatível com Airflow 3.4.1) em `airflow/requirements.txt`, instalado com as constraints 3.4.1. `dbt-core==1.12.8` e `dbt-postgres==1.11.0` num venv separado `/opt/dbt-venv`, criado no `airflow/Dockerfile` fora das constraints (dbt-postgres sozinho puxaria um dbt-core pre-release).
- Projeto: `airflow/dbt/rag_metrics/`, montado em `/opt/airflow/dbt/rag_metrics`. `profiles.yml` lê `RAG_DB_HOST` (default `postgres`), `RAG_DB_PORT` (default `5432`), `RAG_DB_NAME` e `VTX_DBT_PASSWORD` por `env_var()`, usuário fixo `vtx_dbt`, target `airflow`, 2 threads. Sem Connections do Airflow.
- Execução: `ExecutionMode.LOCAL` com `dbt_executable_path="/opt/dbt-venv/bin/dbt"`. `rag_tenant_metrics_dag.py` é a única DAG que importa `cosmos`.
- Rodar à mão (stack no ar): `docker compose exec airflow-scheduler /opt/dbt-venv/bin/dbt build --project-dir /opt/airflow/dbt/rag_metrics --profiles-dir /opt/airflow/dbt/rag_metrics`. `target/`, `logs/` e `.user.yml` são gitignorados; não versione.
- Nunca deixe o dbt dropar ou recriar o schema `analytics`: os default privileges de `vtx_bi` estão nele. Sem `DROP SCHEMA` em hooks/macros; tabelas recriadas pelo dbt herdam o grant pelo default privilege.
- CI: job `dbt-parse` roda `dbt parse --project-dir airflow/dbt/rag_metrics --profiles-dir airflow/dbt/rag_metrics` com `RAG_DB_NAME=rag` e `VTX_DBT_PASSWORD=ci-placeholder` (não exige banco).
