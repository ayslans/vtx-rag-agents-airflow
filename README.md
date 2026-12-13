# vtx-rag-agents-airflow

[![CI main](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?branch=main&event=push&label=CI%20main&logo=githubactions&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=branch%3Amain)
[![PR checks](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?event=pull_request&label=PR%20checks&logo=github&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=event%3Apull_request)
![License](https://img.shields.io/badge/License-MIT-green.svg)

**API & agent**
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20SSE-009688?logo=fastapi&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?logo=pydantic&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-AsyncPostgresSaver-1C3C3C?logo=langchain&logoColor=white)
![OpenAI](https://img.shields.io/badge/OpenAI-Embeddings%20%2B%20LLM-412991?logo=openai&logoColor=white)

**Pipeline & metrics**
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Astronomer Cosmos](https://img.shields.io/badge/Astronomer%20Cosmos-1.16.0-6B4FBB)
![dbt](https://img.shields.io/badge/dbt--core-1.12.8-FF694B?logo=dbt&logoColor=white)
![PyMuPDF](https://img.shields.io/badge/PyMuPDF-1.25.3-00A3E0)

**Data & storage**
![PostgreSQL](https://img.shields.io/badge/PostgreSQL%2016-pgvector%20%2B%20RLS-4169E1?logo=postgresql&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3%20compatible-C72E49?logo=minio&logoColor=white)
![pgAdmin](https://img.shields.io/badge/pgAdmin%204-9.20.0-336791?logo=postgresql&logoColor=white)

**Infrastructure & quality**
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-local%20stack-2496ED?logo=docker&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-CI-2088FF?logo=githubactions&logoColor=white)
![Jenkins](https://img.shields.io/badge/Jenkins-2.580.3-D24939?logo=jenkins&logoColor=white)
![Dependabot](https://img.shields.io/badge/Dependabot-weekly-025E8C?logo=dependabot&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-0.8.6-D7FF64?logo=ruff&logoColor=black)
![Pytest](https://img.shields.io/badge/Pytest-unit%20%2B%20E2E-0A9EDC?logo=pytest&logoColor=white)

Multi-tenant RAG reference architecture. **Apache Airflow** runs the offline plane (ingestion, AI curation with human review, maintenance and metrics); **FastAPI + LangGraph** serve the online plane (hybrid search and a stateful agent). Both share one **PostgreSQL 16 + pgvector** database, isolated per tenant by Row-Level Security.

> **Requires an OpenAI API key.** Embeddings, agent responses and curation call OpenAI. Set a real `OPENAI_API_KEY` in `.env`; an empty key or the `sk-proj-replace` placeholder fails at startup.

---

## Contents

1. [What it does](#what-it-does)
2. [Architecture](#architecture)
3. [Design decisions](#design-decisions)
4. [Getting started](#getting-started)
5. [Services and API](#services-and-api)
6. [Data and metrics](#data-and-metrics)
7. [Operations](#operations)
8. [Testing and CI](#testing-and-ci)
9. [Repository layout](#repository-layout)
10. [Further reading](#further-reading)

---

## What it does

| Capability | What happens | Where |
| :--- | :--- | :--- |
| **Document ingestion** | PDF, TXT and Markdown files in MinIO (`raw-documents/<tenant_id>/`) are hashed, chunked, embedded and stored in pgvector. Unchanged files are skipped by SHA-256, so re-runs cost nothing. | DAG `rag_document_ingestion` |
| **AI curation with human review** | Agents summarize, classify and review every indexed document. Safe documents are published directly; documents with personal data, low confidence or an agent failure wait for an operator (24h, discarded if unanswered). | DAG `rag_document_curation` |
| **Per-tenant metrics** | Every pipeline outcome is recorded in Postgres. A dbt project, orchestrated by Astronomer Cosmos, builds daily metrics per tenant for BI. | DAG `rag_tenant_metrics` |
| **Search and agent API** | Hybrid search (vector + full text, fused with RRF) and a LangGraph agent with persistent memory, always scoped to the `X-Tenant-ID` tenant. The agent can trigger re-ingestion in Airflow. | `api/` (FastAPI) |

---

## Architecture

```mermaid
flowchart LR
    subgraph OFFLINE["Offline plane: Apache Airflow 3.4"]
        direction TB
        MINIO[("MinIO<br/>raw-documents/&lt;tenant&gt;/")]
        ING["rag_document_ingestion"]
        CUR["rag_document_curation<br/>agents + human review"]
        MET["rag_tenant_metrics<br/>Cosmos + dbt"]
        PRUNE["rag_agent_memory_pruning<br/>daily 03:00 UTC"]
        MINIO --> ING
        ING -.->|"Asset rag_indexed_documents"| CUR
        ING -.->|"Asset"| MET
        CUR -.->|"Asset rag_curated_documents"| MET
    end

    subgraph DATA["PostgreSQL 16 + pgvector"]
        direction TB
        PUB[("public<br/>documents, chunks, events<br/>forced RLS")]
        MEM[("agent_memory<br/>LangGraph checkpoints")]
        AN[("analytics<br/>daily tenant metrics")]
    end

    subgraph ONLINE["Online plane: FastAPI + LangGraph"]
        direction TB
        CLIENT["Client<br/>X-Tenant-ID"]
        API["FastAPI :8200<br/>search, chat (SSE), history"]
        CLIENT --> API
    end

    ING --> PUB
    CUR --> PUB
    PRUNE --> MEM
    MET -->|"vtx_dbt"| AN
    API -->|"vtx_app, RLS"| PUB
    API --> MEM
    API -.->|"Airflow REST"| ING
```

The two planes deploy independently and only meet in PostgreSQL. Airflow owns batch work and every write to `analytics`; the API only reads documents and owns conversation memory. The full pipeline reference (tasks, trigger rules, Assets, tables, extension points) lives in [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md).

---

## Design decisions

| Decision | Why |
| :--- | :--- |
| **Row-Level Security per tenant** | The API connects as `vtx_app` (`NOBYPASSRLS`) and sets `app.current_tenant` in every transaction, so an application bug cannot leak another tenant's data. |
| **Hybrid search in SQL** | HNSW (cosine) and a Portuguese GIN `tsvector` are fused with Reciprocal Rank Fusion (`k = 60`) inside `hybrid_search_chunks()`, catching both meaning and exact terms. |
| **Idempotent ingestion** | SHA-256 dedup before any embedding call; a changed file replaces its chunks in one transaction. The API delegates re-ingestion to Airflow instead of blocking. |
| **Human review before publishing** | Nothing flagged (PII, confidence below 0.6, agent error) is stored without approval; a missing or expired answer means discard. |
| **Metrics outside the critical path** | `rag_tenant_metrics` is a separate DAG triggered by Assets, so a dbt failure never blocks ingestion or curation. dbt runs in its own virtualenv, away from Airflow's constraints. |
| **Bounded agent memory** | Checkpoints are scoped as `<tenant_id>:<thread_id>`, survive restarts, and are compacted daily with a functional index and `VACUUM`. |

---

## Getting started

**Prerequisites:** Docker with Compose v2, `make`, Python 3.11+ and a POSIX shell (Linux, macOS or WSL).

```bash
git clone https://github.com/ayslans/vtx-rag-agents-airflow.git
cd vtx-rag-agents-airflow

make env          # creates .env and generates all local secrets; then set OPENAI_API_KEY
make build up     # builds images and starts the stack
make dags-sync    # registers DAGs and fails on import errors
make seed         # uploads sample files for tenant_alpha and tenant_beta
make dag-ingest   # runs ingestion; curation and metrics follow automatically
```

Try the API:

```bash
curl -s -X POST http://127.0.0.1:8200/v1/search \
  -H "Content-Type: application/json" -H "X-Tenant-ID: tenant_alpha" \
  -d '{"query": "Airflow SHA-256 HNSW", "top_k": 3}'

curl -N -X POST http://127.0.0.1:8200/v1/agent/chat \
  -H "Content-Type: application/json" -H "X-Tenant-ID: tenant_alpha" \
  -d '{"message": "How does multi-tenant isolation work?", "thread_id": "demo-01"}'
```

Running `make dag-ingest` again shows deduplication: every file is reported as `skipped`.

---

## Services and API

All ports are bound to `127.0.0.1`.

| Service | URL | Login |
| :--- | :--- | :--- |
| FastAPI (Swagger UI) | `http://127.0.0.1:8200/docs` | header `X-Tenant-ID` |
| Airflow UI | `http://127.0.0.1:8080` | `admin` / `admin` |
| MinIO console | `http://127.0.0.1:9001` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL | `127.0.0.1:5632` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| pgAdmin (read-only BI) | `http://127.0.0.1:5050` | `PGADMIN_DEFAULT_EMAIL` / `PGADMIN_DEFAULT_PASSWORD` |
| Jenkins (optional) | `http://127.0.0.1:8090` | `admin` / `JENKINS_ADMIN_PASSWORD` |

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | Database and checkpointer status |
| `POST` | `/v1/search` | Tenant-scoped hybrid search |
| `POST` | `/v1/agent/chat` | Agent response streamed as SSE (`status`, `sources`, `tool_result`, `token`, `done`) |
| `GET` | `/v1/agent/threads/{thread_id}/history` | Persisted conversation history for the tenant |
| `POST` | `/v1/ingestion/trigger` | Starts `rag_document_ingestion` for the tenant |

---

## Data and metrics

The pipeline records every outcome in append-only tables: `ingestion_events` (one row per file), `curation_decisions` (route, decision and who decided: policy, operator or timeout) and `memory_pruning_runs`. The dbt project `airflow/dbt/rag_metrics` turns them into daily tables in the `analytics` schema, one row per tenant and UTC day:

| Table | Main metrics |
| :--- | :--- |
| `tenant_document_metrics_daily` | documents indexed, duplicates skipped, empty files, chunks created, running totals |
| `tenant_curation_metrics_daily` | documents curated, published automatically, sent to review, with PII, agent errors, confidence (avg, p50, p90) |
| `tenant_review_metrics_daily` | reviews requested, approved, discarded by an operator, expired, review time (avg, p90) |

Access is split by role: `vtx_dbt` writes `analytics`, and `vtx_bi` only reads it. pgAdmin ships with a preconfigured "VTX RAG (BI)" server for `vtx_bi`; enter `VTX_BI_PASSWORD` when connecting. `analytics` holds aggregates and identifiers only, never document text.

---

## Operations

**Upgrading an existing stack**, with the stack running for step 3:

1. Add the new keys from `.env.example` to `.env` (or delete `.env` and run `make env`).
2. `make build`
3. `make db-migrate` (idempotent SQL migrations; also re-applies role passwords from `.env`)
4. `make up`
5. `make dags-sync`

After upgrading from a version with the old DAG ids, delete them in Airflow: `rag_minio_pgvector_ingestion` and `rag_document_enrichment`. Upgrading from Airflow 2.x requires `make reset`, which wipes local volumes.

| Task | Command |
| :--- | :--- |
| Preview or run memory pruning | `make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=true` |
| Re-curate specific documents | `airflow dags trigger rag_document_curation --conf '{"documents": [...]}'` |
| Approve a flagged document | Airflow UI, *Required Actions*, or the REST call in `docs/architecture/pipeline.md` |
| Follow logs or open psql | `make logs s=api`, `make db-shell` |

---

## Testing and CI

| Check | Command | Where it runs |
| :--- | :--- | :--- |
| Lint (Ruff 0.8.6) | `make lint` | GitHub Actions, Jenkins |
| Unit tests (15 API + 55 Airflow) | `make test` | GitHub Actions, Jenkins |
| dbt project parse | `make dbt-parse` | GitHub Actions, Jenkins |
| Docker image build | `docker build` of `airflow/` and `api/` | Jenkins |
| Full-stack E2E (9 checks) | `make test-e2e` | Locally, needs a real `OPENAI_API_KEY` |

The optional Jenkins server is configured as code in `infra/jenkins/` and starts with `make jenkins-up`. It runs the root `Jenkinsfile`, which calls the same Makefile targets as GitHub Actions. It mounts the Docker socket to build images, which grants root-level access to the host, so use it only locally. Dependabot opens weekly update PRs, and a workflow keeps the version badges above in sync with the pinned versions.

---

## Repository layout

```text
airflow/
  dags/                 four DAGs: ingestion, curation, pruning, tenant metrics
  plugins/rag_pipeline/ pipeline logic (chunking, embeddings, curation agents, repository)
  dbt/rag_metrics/      dbt project for the analytics schema
  tests/                pipeline unit tests
api/
  src/                  FastAPI app (domain, application, infrastructure, interfaces)
  tests/                API unit tests
infra/
  postgres/             init SQL and idempotent migrations
  jenkins/              Jenkins image, plugins and configuration as code
  pgadmin/, minio/      pgAdmin server list and local MinIO build
scripts/                sample seeding, E2E suite, badge sync
docs/architecture/      pipeline reference
Jenkinsfile, Makefile, docker-compose.yml, .env.example
```

---

## Further reading

| Document | For |
| :--- | :--- |
| [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md) | DAGs, data contracts, invariants and extension points |
| [`CLAUDE.md`](CLAUDE.md) / [`AGENTS.md`](AGENTS.md) | Engineering rules for contributors and coding agents |
| [`.env.example`](.env.example) | Every configuration variable |

---

## License

This project is licensed under the [MIT License](LICENSE).
