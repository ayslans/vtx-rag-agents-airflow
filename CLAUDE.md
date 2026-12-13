# CLAUDE.md

Arquitetura de referência RAG multi-tenant: ingestão offline em **Airflow 3.4.1** (MinIO → PyMuPDF → pgvector) e inferência online em **FastAPI + LangGraph** (busca híbrida RRF + agente com memória persistente). Monorepo com dois deployables Python independentes que compartilham apenas o PostgreSQL.

## Stack

| Camada | Tecnologia | Onde |
|---|---|---|
| API online | Python 3.11, FastAPI, asyncpg, LangGraph, `AsyncPostgresSaver` (psycopg3), httpx, openai, pydantic-settings | `api/` (`pyproject.toml`) |
| Pipeline offline | Airflow 3.4.1 (LocalExecutor, TaskFlow; serviços `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer`; auth `FabAuthManager`), psycopg2, boto3, PyMuPDF, openai, astronomer-cosmos 1.16.0 (estável); dbt-core 1.12.8 + dbt-postgres 1.11.0 no venv isolado `/opt/dbt-venv` | `airflow/` (`requirements.txt` com versões fixas; dbt no `Dockerfile`) |
| Dados | PostgreSQL 16 + pgvector (`vector(1536)`, HNSW cosine, GIN tsvector `portuguese`), RLS | `infra/postgres/*.sql` |
| Objetos | MinIO compilado do fonte | `infra/minio/Dockerfile` |
| Orquestração local | Docker Compose, Makefile (POSIX/WSL) | raiz |
| CI | GitHub Actions: Ruff 0.8.6 + Pytest em Python 3.11 | `.github/workflows/ci.yml` |

## Comandos

Make assume shell POSIX (WSL/Linux/macOS): `.venv/bin`, `sed -i`, `id -u`. No Windows nativo, rode os alvos dentro do WSL.

```bash
make env build up ps        # .env + imagens + stack completa
make dags-sync              # reserializa DAGs e falha visível em import errors
make seed && make dag-ingest TENANT=all
make venv                   # .venv com ./api[dev] + pymupdf==1.25.3
make lint                   # ruff check --config api/pyproject.toml api airflow/plugins airflow/dags airflow/tests scripts
make lint-fix
make test-api               # cd api && pytest -v
make test-airflow           # PYTHONPATH=airflow/plugins pytest -v airflow/tests
make ci                     # lint + test (espelho exato do GitHub Actions)
make test-e2e               # exige stack no ar; 8 checagens live
make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=true
make logs s=api | make db-shell | make reset   # reset apaga volumes
```

Rode `make ci` antes de considerar qualquer mudança Python concluída. Mudança em DAG exige também `make dags-sync` com zero import errors.

## Arquitetura (API: Clean Architecture / Ports & Adapters)

```
api/src/
  domain/          entities.py (dataclasses frozen), ports.py (Protocols). Sem I/O, sem dependência externa.
  application/     agent_graph.py (StateGraph), agent_service.py (RagAgentService). Depende só de domain.ports.
  infrastructure/  adapters: postgres_search.py (asyncpg + RLS), embeddings.py, airflow_client.py, config.py (Settings).
  interfaces/http/ app.py (composition root no lifespan, rotas, SSE), schemas.py (Pydantic v2).
```

- Regra de dependência: `interfaces → application → domain ← infrastructure`. Nunca importe `infrastructure` ou `fastapi` em `domain`/`application`.
- Novo adapter: declare o Protocol em `domain/ports.py`, implemente em `infrastructure/`, injete via construtor no `lifespan` de `app.py`. Não instancie adapters dentro de nós do grafo ou de rotas.
- Rotas obtêm dependências por `Depends(get_agent_service)` / `Depends(require_tenant)`; testes trocam via `app.dependency_overrides`.
- Imports são absolutos a partir de `src` (`from domain.ports import ...`), configurados por `pythonpath = ["src"]` e `PYTHONPATH=/app/src` no Dockerfile.

**Airflow**: DAGs em `airflow/dags/` são finas; lógica fica em `airflow/plugins/rag_pipeline/` (importado como `rag_pipeline`). Toda regra nova vai para o plugin e ganha teste em `airflow/tests/`. Configuração só via `PipelineConfig.from_env()`. DAGs importam só de `airflow.sdk` (nunca `airflow.models`/`airflow.decorators`); timetables também vêm de `airflow.sdk` no 3.4.1. Exceção: `rag_tenant_metrics_dag.py` importa `cosmos` (`DbtDag`, `ExecutionMode.LOCAL`, `dbt_executable_path="/opt/dbt-venv/bin/dbt"`); dbt nunca entra no ambiente do Airflow, e a DAG de métricas não é referenciada pelas de ingestão/curadoria (teste estrutural protege). A API dispara DAGs por `POST /auth/token` + `POST /api/v2/dags/{id}/dagRuns` (JWT Bearer, `logical_date: null`); health em `/api/v2/monitor/health`.

## Contrato HTTP (`api/src/interfaces/http/app.py`)

| Rota | Tenant | Resposta |
|---|---|---|
| `GET /health` | não | `status`, `checkpointer` (faz `SELECT 1`) |
| `POST /v1/search` | sim | `SearchResponse` (hits com `rrf_score`) |
| `POST /v1/agent/chat` | sim | SSE `text/event-stream` |
| `GET /v1/agent/threads/{thread_id}/history` | sim | `ThreadHistoryResponse` |
| `POST /v1/ingestion/trigger` | sim | payload do Airflow REST; `httpx.HTTPError → 502` |

- Versione rotas novas sob `/v1`; mudança incompatível de schema exige `/v2`, nunca quebre `/v1` em silêncio.
- `POST /v1/ingestion/trigger` cria um DAG run por chamada (não idempotente na API); a idempotência real está na ingestão (skip por `content_hash`). Não remova esse skip.
- Exceção conhecida: essa rota lê `request.app.state.airflow` direto em vez de `Depends`. Ao tocar nela, extraia um `get_airflow_client` para permitir override em teste.

## Fluxos de dados

1. **Ingestão** (`rag_document_ingestion`, manual/REST): `discover_documents` lista `raw-documents/<tenant_id>/<file>` (`.pdf .txt .md`) → `ingest_document.expand()` (máx. 4 paralelos, retry exponencial) → SHA-256 → skip se `(tenant_id, content_hash)` existe → `chunk_document` (800/120 chars, metadata `filename/page/char_start`) → `BatchEmbedder` (lotes de 64) → `VectorRepository.upsert_document` (DELETE por `source_uri` + INSERT em uma transação) → `summarize_run`.
2. **Busca** (`POST /v1/search`): `X-Tenant-ID` → embed da query → transação asyncpg: `set_config('app.current_tenant', $1, true)` **antes** de `hybrid_search_chunks()` (SECURITY INVOKER, RRF k=60).
3. **Agente** (`POST /v1/agent/chat`, SSE): `router → retrieve_context | trigger_reingestion → synthesize`. Eventos: `status`, `sources` (sem `content`), `tool_result`, `token`, `done`. Thread persistida como `<tenant_id>:<thread_id>` no schema `agent_memory`.
4. **Manutenção** (`rag_agent_memory_pruning`, diário 03:00 UTC): short-circuit se tabelas não existem → garante índice funcional → TTL + compactação `keep_last_n` + blobs órfãos em uma transação → `VACUUM (ANALYZE)` em autocommit só se deletou algo.
5. **Curadoria** (`rag_document_curation`, agendada pelo Asset `rag_indexed_documents`, sem pausa inicial): a ingestão emite `{"documents": [{tenant_id, doc_id}]}` → `collect_documents` (dedup por documento) → `load_text` (texto até `CURATION_MAX_CHARS`; sumiu, descarta) → agentes `summarize`/`classify`/`review` mapeados em paralelo → merge (resumo ≤ 280 chars, ≤ 5 tópicos, confiança em `[0,1]`) → seguros (sem PII e confiança >= 0.6) vão direto a `publish`; sinalizados vão a `human_review` (`HITLOperator`, `Publicar`/`Descartar`, default `Descartar`, 24h) → `publish_reviewed`. Resultado em `documents.metadata->'curation'`. Aprovação manual: UI (Required Actions) ou `PATCH /api/v2/dags/rag_document_curation/dagRuns/{run_id}/taskInstances/human_review/{map_index}/hitlDetails` com `{"chosen_options": ["Publicar"], "params_input": {}}`. Backfill manual (sem evento de Asset, lido de `dag_run.conf` por `documents_from_conf`): `airflow dags trigger rag_document_curation --conf '{"documents": [{"tenant_id": "...", "doc_id": "..."}]}'`.
6. **Falha parcial**: reduces sobre tasks mapeadas (`summarize_run`, `keep_with_text`, `auto_items`, `review_items`) usam `trigger_rule="all_done_min_one_success"`; verificado no 3.4.1, índices que falharam chegam ausentes e, sem nenhum sucesso, o reduce vira `upstream_failed` (não emite Asset vazio). Nunca use `all_done` puro (roda mesmo com tudo falho) nem afrouxe `merge`: o `zip` desalinharia documentos. Um índice falho em `summarize`/`classify`/`review` derrubaria o `merge` inteiro (verificado), por isso os agentes passam por `run_agent`: o erro sobe até a última tentativa (retry) e, nela, vira fallback com `error`, que o `merge_curation` manda ao HITL (default Descartar). Agente novo segue o mesmo padrão. A run fica `success` com índices falhos; olhe o estado das task instances e os logs `agente ... falhou`.

## Regras invioláveis (segurança e multi-tenancy)

- Toda query em `documents`/`document_chunks` roda em transação com `set_config('app.current_tenant', <tenant>, true)` primeiro (`is_local=true`). O teste `test_hybrid_search_sets_rls_tenant_before_query` protege essa ordem; não o enfraqueça.
- A API conecta como `vtx_app` (`NOBYPASSRLS`). Nunca troque `APP_DATABASE_URL` para o usuário admin.
- O Airflow conecta como `POSTGRES_USER` (superusuário, **ignora RLS**). Por isso todo SQL do pipeline mantém `WHERE tenant_id = %s` explícito além do `set_config`.
- Todo endpoint novo exige `Depends(require_tenant)` (400 sem header). Todo thread_id passa por `RagAgentService._scope_thread_id`.
- SQL sempre parametrizado (`$1` asyncpg, `%s` psycopg2). Interpolação f-string só com constantes do módulo (`PRUNING_INDEX_NAME`, `TARGET_TABLES`).
- Segredos vêm de `.env` (gitignored) / variáveis de ambiente. Nunca commite `.env` nem chave real. `AIRFLOW_JWT_SECRET` é obrigatório (todos os serviços Airflow precisam do mesmo valor); `make env` gera. Um `.env` anterior à migração para Airflow 3 exige adicionar `AIRFLOW_JWT_SECRET` à mão (ou apague o `.env` e rode `make env`). Dívida conhecida: senha de `vtx_app` está fixa em `02-rag-schema.sql`, `docker-compose.yml` e no default de `config.py`; não replique o padrão, e ao mexer, mova para variável.
- Agentes de curadoria vivem em `airflow/plugins/rag_pipeline/curation.py` (e `repository.py`), sem importar `airflow`: o CI roda `airflow/tests` sem Airflow. A DAG só faz fiação.
- Nada sinalizado (PII ou confiança < 0.6) é gravado sem aprovação humana; resposta ausente, vazia ou expirada vale `Descartar`.
- O payload do Asset é contrato: mudar exige mudar `build_indexed_event`, `flatten_asset_extras` e `documents_from_conf` juntos.
- `max_active_runs=1` mais um HITL pendente (até 24h) atrasa as próximas runs de curadoria de todos os tenants.
- Texto do documento (até `CURATION_MAX_CHARS`) e o corpo do HITL trafegam por XCom e HITL details no banco de metadados do Airflow, visíveis a qualquer usuário do Airflow. Não amplie o trecho nem inclua dados além do necessário.
- O HITL não define `assigned_users`: qualquer usuário do Airflow com permissão sobre task instances responde o HITL de qualquer tenant.
- O payload de `dag_run.conf` do backfill segue o mesmo contrato do Asset; quem dispara a DAG escolhe tenant e documentos, então restrinja o trigger a operadores.
- Portas publicadas só em `127.0.0.1`. Mantenha assim.
- Validação de entrada em `interfaces/http/schemas.py` com limites (`min_length`, `max_length`, `ge/le`). Campo novo sempre com limite.

## Chave OpenAI (sem modo mock)

- Não existe modo mock. API e pipeline exigem `OPENAI_API_KEY` real: `Settings` (API) recusa vazio ou prefixo `sk-proj-replace` no startup; `require_openai_key` (`rag_pipeline/config.py`) faz o mesmo ao construir `BatchEmbedder`/`CurationAgents`. Não reintroduza fallback silencioso.
- Testes unitários nunca chamam a OpenAI: injete cliente falso pelo parâmetro `client` (`BatchEmbedder`, `CurationAgents`, `AsyncEmbedder`) ou `llm_client` (`RagAgentService`). O CI roda sem chave.
- O E2E exige chave real no `.env` e gera custo de API. Embeddings da ingestão e da busca precisam do mesmo `EMBEDDING_MODEL`/`EMBEDDING_DIMENSIONS`.

## Banco e migrações

- Os SQL em `infra/postgres/` só executam com volume vazio (`docker-entrypoint-initdb.d`). Não há ferramenta de migração. Mudança de schema: edite o SQL idempotente (`IF NOT EXISTS`, `CREATE OR REPLACE`) **e** documente que exige `make reset` ou aplique DDL equivalente manualmente.
- Volume de metadados do Airflow 2.x não migra para 3.x: exige `make reset` (apaga volumes locais).
- Dimensão `1536` está fixa em `vector(1536)` e na assinatura de `hybrid_search_chunks`. `EMBEDDING_DIMENSIONS` diferente exige migração.
- Schema `agent_memory` pertence ao `vtx_app`; tabelas são criadas por `checkpointer.setup()` no startup da API. Não crie DDL dessas tabelas à mão nem toque em `checkpoint_migrations`.
- `CREATE INDEX CONCURRENTLY` e `VACUUM` exigem autocommit (psycopg2: `conn.autocommit = True`; pool psycopg3 já é `autocommit=True`).
- A criação do índice de pruning está duplicada em `app.py::_ensure_checkpoint_pruning_index` e `maintenance.py::ensure_pruning_index`. Mantenha as duas definições idênticas.

## Estilo de código

- Ruff: `E,F,I,UP,B`, linha 120, alvo py311. isort com first-party `application, domain, infrastructure, interfaces, rag_pipeline` e `airflow` forçado como third-party (o diretório `airflow/` na raiz confundiria a classificação; não remova).
- Python 3.11+: `list[str]`, `X | None`, `collections.abc`, `datetime.UTC`.
- Alto nível, baixa abstração: funções curtas, early return, desestruturação, sem metaprogramação ou camadas "para o futuro".
- Ternário para atribuição/retorno simples em uma linha (ex.: `vec = a if cond else b`). Nunca aninhe ternários.
- Entidades e configs imutáveis: `@dataclass(frozen=True)`. Estado do grafo só muda via retorno de dict parcial dos nós.
- Comentário só para o "porquê". Strings de produto e logs do agente seguem em português sem acento (padrão atual de `agent_graph.py`).
- I/O na API é sempre async; nada bloqueante em rota ou nó do grafo. O pipeline Airflow é síncrono.
- Erros externos viram status HTTP explícitos (`httpx.HTTPError → 502`), com `raise ... from exc`.

## Testes

- Unitários com fakes escritos à mão (classes `_Fake*`) e injeção por construtor/`connect_fn`; não use mocks de rede nem banco real em `api/tests` e `airflow/tests`.
- `asyncio_mode = "auto"`: testes async não precisam de decorator.
- Toda mudança de comportamento ganha teste na suíte do deployable afetado. Regras de RLS, escopo de thread, ordem de SQL e dry-run têm testes obrigatórios.
- E2E (`scripts/test_e2e_stack.py`) cobre integração real; rode após mudar SQL, compose, DAG ou contrato HTTP. São 8 checagens e exigem `OPENAI_API_KEY` real; a 8 aceita documento curado ou parado no HITL (o LLM pode sinalizar). Aprovação e timeout do HITL não são cobertos.

## Git e entrega

- Conventional Commits com escopo, como no histórico: `perf(postgres): ...`, `test(e2e): ...`, `docs(release): ...`.
- CI roda em push/PR para `main`; mantenha `make ci` verde localmente antes de abrir PR.
- Fixe versões: `airflow/requirements.txt` com `==`; `api/pyproject.toml` com faixas `>=x,<major`.
- Dependabot (`.github/dependabot.yml`) abre PRs semanais (segunda) para pip em `api/` e `airflow/`, GitHub Actions e Dockerfiles, agrupando minor/patch. Bump em `airflow/requirements.txt` precisa caber nas `constraints-3.4.1`: o CI não constrói a imagem, então rode `make build` antes de aceitar. `apache/airflow` é ignorado de propósito; upgrade do Airflow é manual.
- Dívida a corrigir quando tocar: `api/src/vtx_rag_api.egg-info/` está versionado (deveria estar no `.gitignore`); versão da API diverge (`0.2.0` em `app.py`, `0.1.0` no `pyproject.toml`); `infra/minio/Dockerfile` clona o HEAD do MinIO (fixe uma tag para reprodutibilidade).

## Diretrizes de evolução (não implemente sem demanda)

- Ferramenta de migração (Alembic/sqitch) quando o schema começar a mudar com dados a preservar.
- Autenticação real (JWT/OIDC) derivando o tenant do token em vez de confiar em `X-Tenant-ID`. Hoje o header é confiável apenas atrás de um gateway autenticado.
- Pacote compartilhado para o SQL de índice se a duplicação crescer além desses dois pontos.
- Logs estruturados (JSON), métricas e tracing (OpenTelemetry) quando houver ambiente além do local.
- Rate limiting e circuit breaker nas chamadas OpenAI/Airflow quando houver tráfego real.
- Executor distribuído (Celery/K8s) no Airflow apenas se o volume de ingestão exceder o LocalExecutor.
- Não introduza microsserviços, Event Sourcing ou CQRS: o desenho atual (dois planos + Postgres único) é intencional.
