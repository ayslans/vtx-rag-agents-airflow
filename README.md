# vtx-rag-agents-airflow

[![CI main](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?branch=main&event=push&label=CI%20main&logo=githubactions&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=branch%3Amain)
[![PR checks](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?event=pull_request&label=PR%20checks&logo=github&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=event%3Apull_request)
![License](https://img.shields.io/badge/License-MIT-green.svg)

**API e agente**
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20SSE-009688?logo=fastapi&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?logo=pydantic&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-AsyncPostgresSaver-1C3C3C?logo=langchain&logoColor=white)
![OpenAI](https://img.shields.io/badge/OpenAI-Embeddings%20%2B%20LLM-412991?logo=openai&logoColor=white)

**Pipeline e métricas**
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Astronomer Cosmos](https://img.shields.io/badge/Astronomer%20Cosmos-1.16.0-6B4FBB)
![dbt](https://img.shields.io/badge/dbt--core-1.12.8-FF694B?logo=dbt&logoColor=white)
![PyMuPDF](https://img.shields.io/badge/PyMuPDF-1.25.3-00A3E0)

**Dados e armazenamento**
![PostgreSQL](https://img.shields.io/badge/PostgreSQL%2016-pgvector%20%2B%20RLS-4169E1?logo=postgresql&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3%20compatible-C72E49?logo=minio&logoColor=white)
![pgAdmin](https://img.shields.io/badge/pgAdmin%204-9.20.0-336791?logo=postgresql&logoColor=white)

**Infraestrutura e qualidade**
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-local%20stack-2496ED?logo=docker&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-CI-2088FF?logo=githubactions&logoColor=white)
![Jenkins](https://img.shields.io/badge/Jenkins-2.580.3-D24939?logo=jenkins&logoColor=white)
![Dependabot](https://img.shields.io/badge/Dependabot-weekly-025E8C?logo=dependabot&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-0.8.6-D7FF64?logo=ruff&logoColor=black)
![Pytest](https://img.shields.io/badge/Pytest-unit%20%2B%20E2E-0A9EDC?logo=pytest&logoColor=white)

Production-oriented reference architecture combining **Apache Airflow**, **PostgreSQL (`pgvector`)**, **MinIO (S3)**, **LangGraph**, and **FastAPI** to separate **resilient offline ingestion & maintenance** from **low-latency online multi-tenant agent inference**.

> **Requires an OpenAI API key:** API and pipeline call OpenAI for embeddings, agent routing/synthesis and curation. Set a real `OPENAI_API_KEY` in `.env`; an empty key or the `sk-proj-replace` placeholder fails fast at startup.

## O que o projeto faz

Uma plataforma de busca e de assistente sobre documentos corporativos, isolada por tenant (cliente). Em quatro partes:

1. **Ingestão de documentos.** Arquivos PDF, TXT e Markdown enviados ao MinIO em `raw-documents/<tenant_id>/` são lidos, divididos em trechos, convertidos em embeddings e gravados no PostgreSQL (pgvector). Arquivos repetidos são reconhecidos pelo SHA-256 e não geram custo de novo. DAG `rag_document_ingestion`.
2. **Curadoria com revisão humana.** Cada documento indexado recebe resumo, tópicos e uma revisão de qualidade feitos por agentes de IA. Documentos seguros são publicados direto; documentos com dados pessoais, baixa confiança ou falha de agente aguardam aprovação de um operador no Airflow (24h; sem resposta, são descartados). DAG `rag_document_curation`.
3. **Métricas por tenant.** Todo resultado do pipeline vira linha no banco (`ingestion_events`, `curation_decisions`, `memory_pruning_runs`). Um projeto dbt, orquestrado pelo Astronomer Cosmos, consolida métricas diárias por tenant no schema `analytics`, lidas por operadores no pgAdmin ou numa ferramenta de BI. DAG `rag_tenant_metrics`.
4. **API do agente.** FastAPI com busca híbrida (vetorial + texto, RRF) e um agente LangGraph com memória persistente por conversa, ambos restritos ao tenant do header `X-Tenant-ID` por Row-Level Security. O agente também pode pedir reingestão ao Airflow.

Arquitetura detalhada do pipeline (DAGs, contratos de dados, invariantes, pontos de extensão, Cosmos e dbt): [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md).

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph OFFLINE["Offline Plane: Apache Airflow 3.4 (LocalExecutor)"]
        direction TB
        MINIO[("MinIO S3<br/>bucket: raw-documents<br/>&lt;tenant_id&gt;/&lt;file&gt;")]
        DAG_ING["DAG: rag_document_ingestion<br/>TaskFlow + Dynamic Task Mapping<br/>SHA-256 Dedup • PyMuPDF • Batch Embed"]
        DAG_PRUNE["DAG: rag_agent_memory_pruning<br/>Daily 03:00 UTC • Short-Circuit<br/>Functional Index • Pruning • VACUUM"]
        DAG_CUR["DAG: rag_document_curation<br/>Asset-triggered • Summary / Topics / Review Agents<br/>HITL Approval (HITLOperator)"]
        DAG_MET["DAG: rag_tenant_metrics<br/>Cosmos DbtDag • Daily 04:00 UTC + Assets"]
        MINIO --> DAG_ING
        DAG_ING -.->|"Asset: rag_indexed_documents"| DAG_CUR
        DAG_ING -.->|"Asset: rag_indexed_documents"| DAG_MET
        DAG_CUR -.->|"Asset: rag_curated_documents"| DAG_MET
    end

    subgraph DATA["Unified Data Layer: PostgreSQL 16 (pgvector)"]
        direction TB
        PG_RAG[("Schema: public<br/>documents &amp; document_chunks<br/>HNSW (cosine) + GIN (tsvector)<br/>FORCE RLS + hybrid_search_chunks()<br/>+ pipeline event tables")]
        PG_MEM[("Schema: agent_memory<br/>checkpoints • checkpoint_blobs<br/>checkpoint_writes • Functional TS Index<br/>Owned by vtx_app")]
        PG_AN[("Schema: analytics<br/>tenant_*_metrics_daily<br/>Owned by vtx_dbt • read by vtx_bi")]
    end

    subgraph ONLINE["Online Plane: FastAPI (Clean Architecture)"]
        direction TB
        CLIENT["Client / App<br/>Header: X-Tenant-ID"]
        API["FastAPI Async API (:8200)<br/>POST /v1/search<br/>POST /v1/agent/chat (SSE)<br/>GET /v1/agent/threads/:id/history"]
        GRAPH["LangGraph StateGraph<br/>router → retrieve_context | trigger_reingestion → synthesize"]
        CLIENT --> API --> GRAPH
    end

    DAG_ING -->|"Transactional Upsert<br/>set_config(current_tenant)"| PG_RAG
    DAG_CUR -->|"metadata.curation<br/>WHERE tenant_id"| PG_RAG
    DAG_PRUNE -->|"Prune + Orphan Blobs<br/>+ VACUUM ANALYZE"| PG_MEM
    DAG_MET -->|"dbt run + test (vtx_dbt)"| PG_AN
    GRAPH -->|"Role: vtx_app (NOBYPASSRLS)<br/>Hybrid RRF Search"| PG_RAG
    GRAPH -->|"AsyncPostgresSaver<br/>thread_id = tenant:thread"| PG_MEM
    GRAPH -.->|"DAG-as-a-Tool<br/>Airflow REST API"| DAG_ING
```

---

## Key Engineering Decisions

### 1. Multi-Tenant Isolation via PostgreSQL Row-Level Security (RLS)
* **Least-privilege runtime role:** The FastAPI service connects exclusively as `vtx_app` (`NOSUPERUSER NOBYPASSRLS`), preventing accidental cross-tenant reads even in case of application-level bugs.
* **Transaction-scoped enforcement:** Both `documents` and `document_chunks` enforce `ENABLE` and `FORCE ROW LEVEL SECURITY`. Every search transaction executes `SELECT set_config('app.current_tenant', $1, true)` before calling `hybrid_search_chunks(...)` (`SECURITY INVOKER`).
* **Mandatory tenant boundary:** All HTTP endpoints require the `X-Tenant-ID` header (`400 Bad Request` if missing).

### 2. Hybrid Search (HNSW + GIN) with SQL Reciprocal Rank Fusion (RRF)
* **Dense + Lexical in one query:** `document_chunks` pairs a `vector(1536)` column indexed with **HNSW** (`vector_cosine_ops`, `m = 16`, `ef_construction = 64`) and a stored generated Portuguese `tsvector` column indexed with **GIN**.
* **In-database fusion:** `hybrid_search_chunks(query_text, query_embedding, match_count, rrf_k)` fuses semantic and keyword rankings via Reciprocal Rank Fusion (`k = 60`) directly in PostgreSQL, capturing both conceptual intent and exact identifiers (codes, acronyms, compliance terms).

### 3. Idempotent Offline Ingestion & DAG-as-a-Tool
* **SHA-256 deduplication:** Each file under `<tenant_id>/<filename>` in MinIO is hashed before chunking or calling embedding APIs, eliminating redundant token spend on re-runs.
* **Dynamic Task Mapping:** `rag_document_ingestion` uses Airflow's TaskFlow API (`.expand()`) with bounded concurrency (`max_active_tis_per_dag=4`) and exponential backoff retries.
* **Atomic updates:** Re-ingesting a modified `source_uri` deletes stale chunks and inserts new vectors inside a single PostgreSQL transaction.
* **DAG-as-a-Tool:** Heavy batch re-indexing is delegated back to Airflow via REST API (`POST /api/v2/dags/{dag_id}/dagRuns` with a JWT from `POST /auth/token`) rather than blocking online API workers.

### 4. Stateful LangGraph Agent with `AsyncPostgresSaver`
* **Explicit `StateGraph`:** Routes between `retrieve_context`, `trigger_reingestion`, and `synthesize`, streaming lifecycle status, citations (`sources`), tool outputs, and tokens over **Server-Sent Events (SSE)**.
* **Isolated memory schema:** Checkpoints live in a dedicated `agent_memory` schema (via `search_path=agent_memory,public` on a `psycopg3` `AsyncConnectionPool` with `autocommit=True` and `prepare_threshold=0`), keeping `public` schema DDL locked down.
* **Tenant-scoped threads:** Thread identifiers are namespaced as `<tenant_id>:<thread_id>`, preventing cross-tenant history access even when two tenants pass the same `thread_id`.

### 5. Automated Checkpoint Pruning, Functional Timestamp Index & `VACUUM`
* **Unbounded state prevention:** The scheduled DAG `rag_agent_memory_pruning` (`0 3 * * *`) applies two policies in a single transaction:
  1. **TTL expiration (`retention_days`):** Deletes entire inactive threads based on `MAX(agent_memory.extract_checkpoint_ts(checkpoint))`.
  2. **Active compaction (`keep_last_n`):** Retains only the latest *N* checkpoints per active thread and cleans up unreferenced `checkpoint_blobs` via `LATERAL jsonb_each_text(checkpoint->'channel_versions')`.
* **Migration-safe functional index:** An `IMMUTABLE STRICT PARALLEL SAFE` wrapper (`agent_memory.extract_checkpoint_ts(JSONB)`) backs a composite B-tree index (`idx_vtx_checkpoints_thread_ns_ts_desc`) created via `CREATE INDEX CONCURRENTLY IF NOT EXISTS` after `checkpointer.setup()`, eliminating `Sort` nodes in window-function compaction without touching `checkpoint_migrations`.
* **Safe operations:** Supports `dry_run=true` previews, uses `@task.short_circuit` if tables are not yet initialized, and runs `VACUUM (ANALYZE)` with `autocommit=True` only when rows were actually deleted.

### 6. Multi-Agent Curation with Human Review
* **Asset-driven:** each ingestion run emits the Asset `rag_indexed_documents`; the DAG `rag_document_curation` (unpaused on creation) runs on it.
* **Flow:** `collect_documents` → `load_text` → `keep_with_text` → `summarize` / `classify` / `review` (mapped per document, in parallel) → merge → documents with no PII and confidence >= 0.6 are published directly; the rest go to `human_review` (`HITLOperator`, options `Publicar` / `Descartar`, default `Descartar`, 24h timeout) → `publish_reviewed`.
* **Result:** stored in `documents.metadata->'curation'`.
* **Partial failures:** reduce steps (`summarize_run`, `keep_with_text`, `auto_items`, `review_items`) use `all_done_min_one_success`, so a document that fails ingestion or text loading no longer drops the batch; if nothing succeeds they end `upstream_failed`. Agent tasks (`summarize`, `classify`, `review`) retry normally, and on the last attempt a failure becomes a marked fallback that sends the document to human review (default `Descartar`) instead of failing the zipped `merge` for every tenant.
* **Manual backfill:** a run without an Asset event reads the same payload from `conf` (use it to re-curate documents after a failure):
  ```bash
  docker compose exec airflow-scheduler airflow dags trigger rag_document_curation \
    --conf '{"documents": [{"tenant_id": "tenant_alpha", "doc_id": "<uuid>"}]}'
  ```
* **Manual approval:** open the run in the Airflow UI and answer under *Required Actions*, or call the REST API (JWT from `POST /auth/token`):
  ```bash
  curl -X PATCH "http://127.0.0.1:8080/api/v2/dags/rag_document_curation/dagRuns/<run_id>/taskInstances/human_review/<map_index>/hitlDetails" \
    -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
    -d '{"chosen_options": ["Publicar"], "params_input": {}}'
  ```

### 7. Pipeline Events & Tenant Metrics (dbt + Cosmos)
* **Eventos no banco:** `ingest_document` grava uma linha por arquivo em `ingestion_events` (`indexed`, `skipped`, `empty`); `publish`, `publish_reviewed` e `keep_with_text` gravam uma decisão por documento em `curation_decisions` (`route`, `decision`, `decision_source`: `policy`, `operator`, `timeout` ou `unknown`); o pruning grava `memory_pruning_runs`. Tabelas append-only, sem FK para `documents`, com RLS forçado onde há `tenant_id`.
* **Métricas:** a DAG `rag_tenant_metrics` (`DbtDag`, `astronomer-cosmos==1.16.0`, `ExecutionMode.LOCAL`) roda o projeto `airflow/dbt/rag_metrics` às 04:00 UTC e após cada evento `rag_indexed_documents` ou `rag_curated_documents`. dbt (`dbt-core==1.12.8`, `dbt-postgres==1.11.0`) vive num venv isolado em `/opt/dbt-venv` e não disputa as constraints do Airflow. Falha nas métricas não afeta ingestão nem curadoria.
* **Tabelas em `analytics`** (dia sempre em UTC, uma linha por `tenant_id` e `metric_date`, com testes dbt `not_null`, unicidade e `accepted_values`):

  | Tabela | Métricas |
  | :--- | :--- |
  | `tenant_document_metrics_daily` | `documents_indexed`, `duplicates_skipped` (tentativas de reprocesso), `empty_files`, `chunks_created`, `documents_total`, `chunks_total` |
  | `tenant_curation_metrics_daily` | `documents_curated`, `published_automatic`, `sent_to_review`, `with_pii`, `agent_errors`, `confidence_avg`, `confidence_p50`, `confidence_p90` |
  | `tenant_review_metrics_daily` | `reviews_requested`, `reviews_approved`, `reviews_discarded_by_operator`, `reviews_expired`, `review_minutes_avg`, `review_minutes_p90` |

* **Sem conteúdo de documento:** `analytics` só tem agregados e identificadores. `vtx_dbt` (BYPASSRLS) lê as tabelas de origem; `vtx_bi` (NOBYPASSRLS) só lê `analytics`.
* **Histórico anterior ao upgrade:** a migração `002` cria linhas `run_id = 'backfill'` a partir do estado atual (documentos indexados e curadorias publicadas). Elas aparecem nas métricas como eventos históricos; descartes anteriores ao upgrade não são recuperáveis. Detalhes em `docs/architecture/pipeline.md`.

### 8. Reproducible Local MinIO Build
* MinIO is compiled from source in a multi-stage Go/Alpine Dockerfile (`infra/minio/Dockerfile`) so `docker compose` remains reproducible without relying on deprecated public Community images on Docker Hub, and bucket provisioning runs via `boto3`.

---

## Repository Structure

```text
vtx-rag-agents-airflow/
├── .github/workflows/ci.yml              # Ruff lint + Pytest unit suites + dbt parse
├── airflow/
│   ├── Dockerfile                        # Custom Airflow 3.4.1 + PyMuPDF/boto3/pgvector/Cosmos; dbt in /opt/dbt-venv
│   ├── dags/
│   │   ├── rag_document_ingestion_dag.py # MinIO → SHA-256 → PyMuPDF → pgvector
│   │   ├── rag_document_curation_dag.py  # Asset-triggered multi-agent curation + HITL
│   │   ├── rag_agent_memory_pruning_dag.py # Daily functional-index pruning + VACUUM
│   │   └── rag_tenant_metrics_dag.py     # Cosmos DbtDag: daily tenant metrics in analytics
│   ├── dbt/rag_metrics/                  # dbt project (staging views + daily marts + tests)
│   ├── plugins/rag_pipeline/             # Reusable ingestion, curation, pruning & event-recording modules
│   └── tests/                            # Unit tests (chunking, embeddings, pruning, curation, repository, DAG structure)
├── api/
│   ├── Dockerfile                        # Async FastAPI + LangGraph container
│   ├── pyproject.toml                    # Dependencies, Pytest & Ruff config
│   ├── src/
│   │   ├── domain/                       # Entities & Ports (Protocols)
│   │   ├── application/                  # LangGraph StateGraph & Agent Service
│   │   ├── infrastructure/               # asyncpg RLS repo, embedder, Airflow client
│   │   └── interfaces/http/              # FastAPI app, lifespan & Pydantic schemas
│   └── tests/                            # Unit tests (RLS ordering, multi-turn SSE, Airflow client)
├── docs/architecture/pipeline.md         # Pipeline reference for engineers and AI agents
├── infra/
│   ├── minio/Dockerfile                  # Multi-stage local MinIO build
│   ├── pgadmin/servers.json              # Preconfigured read-only BI server (vtx_bi)
│   └── postgres/                         # Init SQL (airflow_meta, pgvector+RLS, agent_memory) + migrations/
├── scripts/
│   ├── seed_minio_samples.py             # Multi-tenant sample PDF + Markdown uploader
│   └── test_e2e_stack.py                 # 9-step full-stack E2E verification suite
├── docker-compose.yml                    # Full stack (non-conflicting host ports)
├── Makefile                              # Standardized dev, Docker, DAG, E2E & CI commands
├── LICENSE                               # MIT License
└── .env.example                          # Environment variables template
```

---

## Quickstart (Makefile)

### Prerequisites
* Docker + Docker Compose v2
* `make` and Python 3.11+ (for local lint, unit tests, and E2E verification)

### 1. Bootstrap & Start the Stack
```bash
git clone [https://github.com/ayslans/vtx-rag-agents-airflow.git](https://github.com/ayslans/vtx-rag-agents-airflow.git)
cd vtx-rag-agents-airflow

make env        # Generates .env with your host AIRFLOW_UID
make build      # Builds airflow, local MinIO, and API images cleanly
make up         # Starts PostgreSQL, MinIO, Airflow, and FastAPI
make ps         # Verify all services are healthy/running
```

### Atualizar uma stack existente

Nesta ordem, com a stack no ar para o passo 3:

1. **`.env`:** acrescente `VTX_DBT_PASSWORD`, `VTX_BI_PASSWORD`, `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD` e `PGADMIN_PORT` (ou apague o `.env` e rode `make env`, que gera as senhas). Renomeie `ENRICHMENT_MODEL`/`ENRICHMENT_MAX_CHARS` para `CURATION_MODEL`/`CURATION_MAX_CHARS` (não há fallback para os nomes antigos).
2. **`make build`:** a imagem do Airflow passa a ter o Cosmos e o venv do dbt.
3. **`make db-migrate`:** aplica `infra/postgres/migrations/*.sql` (idempotente): move `documents.metadata->'enrichment'` para `'curation'`, cria as tabelas de eventos com backfill e cria o schema `analytics` com os roles `vtx_dbt`/`vtx_bi`. Rodar de novo também reaplica as senhas do `.env`: os containers do Airflow mantêm o `VTX_DBT_PASSWORD` antigo até `make up` recriá-los, e os usuários do pgAdmin informam a nova senha do BI.
4. **`make up`:** recria os serviços com o novo ambiente e sobe o pgAdmin.
5. **`make dags-sync`:** registra `rag_document_ingestion`, `rag_document_curation`, `rag_agent_memory_pruning` e `rag_tenant_metrics` sem import errors.

Depois do upgrade, remova os ids antigos das DAGs (recomendado): `rag_minio_pgvector_ingestion` virou `rag_document_ingestion` e `rag_document_enrichment` virou `rag_document_curation`. Os ids antigos continuam no banco de metadados do Airflow, com histórico, até serem removidos:

```bash
docker compose exec airflow-scheduler airflow dags delete -y rag_minio_pgvector_ingestion
docker compose exec airflow-scheduler airflow dags delete -y rag_document_enrichment
```

> **Upgrading from Airflow 2.x:** the metadata volume is not migrated to 3.x, so run `make reset` (wipes local volumes). An older `.env` also needs `AIRFLOW_JWT_SECRET`, and `AIRFLOW_API_URL` is now the base URL without `/api/v1` (for example `http://127.0.0.1:8080`).

### 2. Sync DAGs, Seed MinIO & Run Ingestion
```bash
make dags-sync  # Registers DAGs and verifies zero import errors
make seed       # Uploads tenant_alpha/arquitetura_rag.pdf & tenant_beta/politica_lgpd.md
make dag-ingest # Unpauses and triggers rag_document_ingestion (default: TENANT=all)
```

> Re-run `make dag-ingest` to observe SHA-256 deduplication (`indexed: 0, skipped: 2` in `summarize_run`).

> **Métricas por tenant:** cada ingestão e cada curadoria disparam `rag_tenant_metrics`, que reconstrói `analytics.*` em cerca de um minuto (também roda às 04:00 UTC). Consulte pelo pgAdmin (abaixo), por exemplo `SELECT * FROM analytics.tenant_document_metrics_daily ORDER BY metric_date DESC;`.

### 3. Verify Everything Automatically (E2E)
```bash
make venv       # Creates .venv and installs dev dependencies
make test-e2e   # Runs all 9 live checks: health, seed, dedup, RLS, SSE, restart, pruning, curation & tenant metrics
```

### 4. Query Hybrid Search, SSE Agent & Persistent Memory Manually
```bash
# 1. Healthcheck
curl -s [http://127.0.0.1:8200/health](http://127.0.0.1:8200/health)

# 2. Hybrid Search (RRF + RLS isolated to tenant_alpha)
curl -s -X POST [http://127.0.0.1:8200/v1/search](http://127.0.0.1:8200/v1/search) \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: tenant_alpha" \
  -d '{"query": "Airflow SHA-256 HNSW", "top_k": 3}' | python3 -m json.tool

# 3. Streaming LangGraph Agent (SSE) with persistent thread_id
curl -N -X POST [http://127.0.0.1:8200/v1/agent/chat](http://127.0.0.1:8200/v1/agent/chat) \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: tenant_alpha" \
  -d '{"message": "Como funciona o isolamento multi-tenant?", "thread_id": "demo-01"}'

# 4. Inspect persisted thread history (survives `docker compose restart api`)
curl -s [http://127.0.0.1:8200/v1/agent/threads/demo-01/history](http://127.0.0.1:8200/v1/agent/threads/demo-01/history) \
  -H "X-Tenant-ID: tenant_alpha" | python3 -m json.tool

# 5. Verify cross-tenant isolation (returns total_messages: 0 for tenant_beta)
curl -s [http://127.0.0.1:8200/v1/agent/threads/demo-01/history](http://127.0.0.1:8200/v1/agent/threads/demo-01/history) \
  -H "X-Tenant-ID: tenant_beta" | python3 -m json.tool
```

### 5. Trigger Checkpoint Maintenance (Dry-Run or Active)
```bash
# Preview eligible checkpoints without deleting
make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=true

# Compact active threads and run VACUUM (ANALYZE)
make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=false
```

---

## Services & Endpoints

| Service | Local URL / Port | Credentials (Default `.env`) |
| :--- | :--- | :--- |
| **FastAPI + Swagger UI** | `http://127.0.0.1:8200/docs` | Header `X-Tenant-ID` |
| **Apache Airflow UI** (`api-server`; health: `/api/v2/monitor/health`) | `http://127.0.0.1:8080` | `admin` / `admin` |
| **MinIO Console** | `http://127.0.0.1:9001` | `minioadmin` / `minioadmin_change_me` |
| **MinIO S3 API** | `http://127.0.0.1:9000` | `minioadmin` / `minioadmin_change_me` |
| **PostgreSQL (`pgvector`)** | `127.0.0.1:5632` | `vtx_admin` / `vtx_secret_change_me` (`vtx_app` for API) |
| **Jenkins** (opcional, `make jenkins-up`) | `http://127.0.0.1:8090` | `admin` / `JENKINS_ADMIN_PASSWORD` |

### pgAdmin (BI, somente leitura)

Acesse `http://127.0.0.1:5050` (porta `PGADMIN_PORT`). Login com `PGADMIN_DEFAULT_EMAIL` (padrão `admin@vtx.local`) e `PGADMIN_DEFAULT_PASSWORD` (gerada por `make env`) do `.env`.

- O pgAdmin recusa e-mails do domínio reservado `.local` por padrão. O compose libera com `PGADMIN_CONFIG_ALLOW_SPECIAL_EMAIL_DOMAINS: "['local']"`; se trocar o e-mail padrão por outro domínio especial, ajuste essa variável.

- O servidor "VTX RAG (BI)" já vem cadastrado (`infra/pgadmin/servers.json`) com o role `vtx_bi`, que só lê o schema `analytics`. Ao conectar, informe a senha `VTX_BI_PASSWORD` do `.env` (não é salva).
- O `servers.json` assume o `POSTGRES_DB` padrão `vtx_rag` (o Compose não templatiza esse JSON). Com outro valor, edite `MaintenanceDB`.
- Para acesso administrativo, cadastre um servidor manualmente (host `postgres`, porta `5432`, usuário `POSTGRES_USER`). O pgAdmin guarda esse cadastro no volume `pgadmin_data`.
- A porta é publicada só em `127.0.0.1`.

### HTTP API Summary

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | Database connectivity and checkpointer status |
| `POST` | `/v1/search` | Tenant-isolated hybrid search (`HNSW + GIN/RRF`) |
| `POST` | `/v1/agent/chat` | LangGraph agent streaming (`status`, `sources`, `tool_result`, `token`, `done`) |
| `GET` | `/v1/agent/threads/{thread_id}/history` | Tenant-scoped persisted conversation history from `agent_memory` |
| `POST` | `/v1/ingestion/trigger` | Triggers `rag_document_ingestion` in Airflow for the active tenant |

---

## Testing & CI

Run the exact same checks enforced by GitHub Actions (`.github/workflows/ci.yml`) plus the live full-stack E2E suite:

```bash
make ci        # Runs Ruff lint + 70 Pytest unit tests (15 API + 55 Airflow)
make test-e2e  # Validates live Docker stack (MinIO, Airflow, RLS, SSE, restart, pruning, curation & tenant metrics)
```

GitHub Actions also runs `dbt parse` on `airflow/dbt/rag_metrics` (job `dbt-parse`, no database needed).

### Jenkins local (opcional)

O `Jenkinsfile` na raiz executa o mesmo CI do GitHub Actions e acrescenta o build das imagens Docker. Os comandos vêm do Makefile, então os dois CIs não divergem.

| Stage | O que roda |
| :--- | :--- |
| Setup | `make venv` com Python 3.11 e `ruff==0.8.6` (mesmo pin do `ci.yml`) |
| Lint | `make lint` |
| Testes (em paralelo) | `make test-api` e `make test-airflow`, com relatório JUnit publicado no build |
| dbt parse | `make dbt-parse` (venv `.dbt-venv` com os pins da imagem do Airflow) |
| Build das imagens | `docker build` de `airflow/` e `api/` com a tag `:jenkins`; pulado se o socket do Docker não estiver disponível |

Para usar o Jenkins já configurado como código (`infra/jenkins/`):

```bash
make jenkins-up   # profile ci do compose; não sobe com make up
```

- Acesse `http://127.0.0.1:8090` (porta `JENKINS_PORT`) com o usuário `admin` e a senha `JENKINS_ADMIN_PASSWORD` do `.env`, gerada por `make env`. Sem a senha, o container não sobe. Acesso anônimo é negado.
- O job `vtx-rag-ci` é criado pelo JCasC (`infra/jenkins/casc.yaml`). Ele verifica a `main` de `JENKINS_REPO_URL` a cada 5 minutos e também pode ser disparado pela interface.
- Imagem, plugins, uv e Docker CLI têm versão fixa em `infra/jenkins/Dockerfile` e `plugins.txt`.
- O Jenkins monta `/var/run/docker.sock` para construir as imagens. Isso dá a ele acesso equivalente a root no host: use só em ambiente local. `DOCKER_GID` no `.env` precisa ser o grupo do socket (`stat -c %g /var/run/docker.sock`); `make env` preenche.
- `.env` anterior a esta versão: acrescente `JENKINS_PORT=8090`, `JENKINS_ADMIN_PASSWORD` (ex.: `openssl rand -hex 24`) e `DOCKER_GID`.
- O E2E não roda no Jenkins: ele exige a `OPENAI_API_KEY` e gera custo de API.

| Suite | Coverage Highlights |
| :--- | :--- |
| **Ruff Lint** | `E`, `F`, `I`, `UP`, `B` rules across `api/`, `airflow/`, and `scripts/` |
| **API Unit Tests (`api/tests/`)** | RLS `set_config` call order before RRF query, mandatory `X-Tenant-ID`, SSE event stream, multi-turn thread persistence, cross-tenant thread isolation, settings reject missing key, Airflow client (JWT then `/api/v2` dag run, fresh token per call, auth and malformed-token failures as `HTTPError`) |
| **Airflow Unit Tests (`airflow/tests/`)** | SHA-256 determinism, Markdown overlap chunking, multipage PyMuPDF extraction, batched embeddings with injected client, fail-fast on missing key, concurrent functional index creation, dry-run rollback, orphan blob cleanup, autocommit `VACUUM (ANALYZE)`, tenant-scoped curation read/write in `VectorRepository`, curation agents (structured output, refusal error, regex PII floor, key required), review thresholds, asset payload and manual backfill, HITL request and decision (operator, timeout, unknown), partial-failure trigger rules, ingestion events, idempotent curation decisions, pruning run records, DAG structure (curation emits `rag_curated_documents`, metrics DAG uses `ExecutionMode.LOCAL` and the dbt venv) |
| **dbt Parse (CI)** | `airflow/dbt/rag_metrics` compiles: sources, staging, marts and tests |
| **Full-Stack E2E (`scripts/test_e2e_stack.py`)** | Healthcheck, MinIO seed, Airflow ingestion & SHA-256 deduplication, HTTP + `vtx_app` RLS enforcement, multi-turn SSE chat, persistence across container restart, checkpoint compaction & post-pruning history readability, multi-agent curation (curated or awaiting HITL), tenant metrics (`rag_tenant_metrics` succeeds, rows for both tenants, `vtx_bi` reads `analytics` and is denied `public.documents`); requires a real `OPENAI_API_KEY` |

---

## License

This project is licensed under the [MIT License](LICENSE).
