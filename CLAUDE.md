# CLAUDE.md

Arquitetura de referência RAG multi-tenant: ingestão offline em **Airflow 3.4.1** (MinIO → PyMuPDF → pgvector) e inferência online em **FastAPI + LangGraph** (busca híbrida RRF + agente com memória persistente). Monorepo com dois deployables Python independentes que compartilham apenas o PostgreSQL.

## Stack

| Camada | Tecnologia | Onde |
|---|---|---|
| API online | Python 3.11, FastAPI, asyncpg, LangGraph, `AsyncPostgresSaver` (psycopg3), httpx, openai, pydantic-settings | `api/` (`pyproject.toml`) |
| Pipeline offline | Airflow 3.4.1 (LocalExecutor, TaskFlow; serviços `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer`; auth `FabAuthManager`), psycopg2, boto3, PyMuPDF, openai, astronomer-cosmos 1.16.0 (estável); dbt-core 1.12.8 + dbt-postgres 1.11.0 no venv isolado `/opt/dbt-venv` | `airflow/` (`requirements.txt` com versões fixas; dbt no `Dockerfile`) |
| Dados | PostgreSQL 16 + pgvector (`vector(1536)`, HNSW cosine, GIN tsvector `portuguese`), RLS; schema `analytics` (dbt) | `infra/postgres/*.sql`, `infra/postgres/migrations/` |
| Métricas | Projeto dbt `rag_metrics` (staging views + marts diários por tenant) | `airflow/dbt/rag_metrics/` |
| Objetos | MinIO compilado do fonte | `infra/minio/Dockerfile` |
| Orquestração local | Docker Compose (inclui pgAdmin `dpage/pgadmin4:9.20.0`), Makefile (POSIX/WSL) | raiz, `infra/pgadmin/servers.json` |
| CI | GitHub Actions: Ruff 0.8.6 + Pytest em Python 3.11 + `dbt parse` | `.github/workflows/ci.yml` |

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
make ci                     # lint + test (o GitHub Actions roda também o job dbt-parse)
make test-e2e               # exige stack no ar e OPENAI_API_KEY real; 9 checagens live
make db-migrate             # reaplica infra/postgres/migrations/*.sql na stack no ar (idempotente)
make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=true
make logs s=api | make db-shell | make reset   # reset apaga volumes
# dbt parse (sem banco), num venv fora do repo com dbt-core==1.12.8 dbt-postgres==1.11.0:
RAG_DB_NAME=rag VTX_DBT_PASSWORD=x dbt parse --project-dir airflow/dbt/rag_metrics --profiles-dir airflow/dbt/rag_metrics
```

Rode `make ci` antes de considerar qualquer mudança Python concluída. Mudança em DAG exige também `make dags-sync` com zero import errors. Mudança em `airflow/dbt/` exige `dbt parse` verde.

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

**Airflow**: DAGs em `airflow/dags/` são finas; lógica fica em `airflow/plugins/rag_pipeline/` (importado como `rag_pipeline`). Toda regra nova vai para o plugin e ganha teste em `airflow/tests/`. Configuração só via `PipelineConfig.from_env()`. DAGs importam só de `airflow.sdk` (nunca `airflow.models`/`airflow.decorators`); timetables (`AssetOrTimeSchedule`, `CronTriggerTimetable`) também vêm de `airflow.sdk` no 3.4.1. Exceções, só para o que o SDK não exporta: `cosmos` em `rag_tenant_metrics_dag.py` (`DbtDag`, `ExecutionMode.LOCAL`, `dbt_executable_path="/opt/dbt-venv/bin/dbt"`) e `airflow.providers.standard.operators.hitl.HITLOperator` na curadoria. dbt nunca entra no ambiente do Airflow, e a DAG de métricas não é referenciada pelas de ingestão/curadoria (teste estrutural protege). A API dispara DAGs por `POST /auth/token` + `POST /api/v2/dags/{id}/dagRuns` (JWT Bearer, `logical_date: null`); health em `/api/v2/monitor/health`.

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

Detalhe do pipeline offline (tasks, trigger rules, retries, Assets, `conf`, tabelas, colunas, marts, pontos de extensão, Cosmos): **`docs/architecture/pipeline.md`**. Leia antes de mexer em DAG, plugin, migração ou dbt, e atualize-o na mesma mudança.

1. **Ingestão** (`rag_document_ingestion`, manual/REST): MinIO `raw-documents/<tenant_id>/<file>` → SHA-256 (skip se já existe) → chunks → embeddings → `upsert_document`; grava `ingestion_events` e emite o Asset `rag_indexed_documents`.
2. **Busca** (`POST /v1/search`): `X-Tenant-ID` → embed da query → transação asyncpg: `set_config('app.current_tenant', $1, true)` **antes** de `hybrid_search_chunks()` (SECURITY INVOKER, RRF k=60).
3. **Agente** (`POST /v1/agent/chat`, SSE): `router → retrieve_context | trigger_reingestion → synthesize`. Eventos: `status`, `sources` (sem `content`), `tool_result`, `token`, `done`. Thread persistida como `<tenant_id>:<thread_id>` no schema `agent_memory`.
4. **Curadoria** (`rag_document_curation`, Asset `rag_indexed_documents` ou `conf` de backfill): agentes `summarize`/`classify`/`review` → seguros vão a `publish`, sinalizados a `human_review` (HITL 24h, default `Descartar`) → `documents.metadata->'curation'` + `curation_decisions`; emite `rag_curated_documents`.
5. **Manutenção** (`rag_agent_memory_pruning`, 03:00 UTC): TTL + compactação de checkpoints + `VACUUM (ANALYZE)`; grava `memory_pruning_runs`.
6. **Métricas** (`rag_tenant_metrics`, `DbtDag`, 04:00 UTC ou qualquer dos dois Assets): dbt lê `public` como `vtx_dbt` e reconstrói `analytics.tenant_{document,curation,review}_metrics_daily`; BI lê como `vtx_bi`.
7. **Falha parcial**: reduces sobre tasks mapeadas usam `all_done_min_one_success`; agentes passam por `run_agent` (fallback na última tentativa vai ao HITL). Nunca use `all_done` puro nem afrouxe `merge`. Agente novo segue o mesmo padrão.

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
- Tabelas de eventos (`ingestion_events`, `curation_decisions`, `memory_pruning_runs`) são histórico append-only sem FK para `documents` (`upsert_document` recria o documento e um `CASCADE` apagaria o histórico). As que têm `tenant_id` levam RLS `ENABLE` + `FORCE`; nenhuma recebe grant para `vtx_app`. Escrita idempotente em retry por chave única (`ON CONFLICT`).
- Roles de métricas: `vtx_dbt` (LOGIN, BYPASSRLS, só `SELECT` nas sources, dono de `analytics`) e `vtx_bi` (LOGIN, NOBYPASSRLS, só `USAGE` + `SELECT` em `analytics` via default privileges). Senhas só por `VTX_DBT_PASSWORD`/`VTX_BI_PASSWORD` do `.env`; nunca fixe senha nova em SQL, compose ou código. Nunca dê a `vtx_bi` acesso a `public`. As views `analytics.stg_*` rodam como `vtx_dbt` (BYPASSRLS): `vtx_bi` enxerga ids, status, `contains_pii`, confiança e modelo de todos os tenants (sem texto); trate-o como acesso de operador.
- Modelos dbt nunca selecionam texto de documento (`document_chunks.content`, `documents.metadata`, resumo): `analytics` só tem agregados e identificadores.
- dbt nunca dropa nem recria o schema `analytics`: os default privileges de `vtx_bi` vivem nele.
- Portas publicadas só em `127.0.0.1`. Mantenha assim.
- Validação de entrada em `interfaces/http/schemas.py` com limites (`min_length`, `max_length`, `ge/le`). Campo novo sempre com limite.

## Chave OpenAI (sem modo mock)

- Não existe modo mock. API e pipeline exigem `OPENAI_API_KEY` real: `Settings` (API) recusa vazio ou prefixo `sk-proj-replace` no startup; `require_openai_key` (`rag_pipeline/config.py`) faz o mesmo ao construir `BatchEmbedder`/`CurationAgents`. Não reintroduza fallback silencioso.
- Testes unitários nunca chamam a OpenAI: injete cliente falso pelo parâmetro `client` (`BatchEmbedder`, `CurationAgents`, `AsyncEmbedder`) ou `llm_client` (`RagAgentService`). O CI roda sem chave.
- O E2E exige chave real no `.env` e gera custo de API. Embeddings da ingestão e da busca precisam do mesmo `EMBEDDING_MODEL`/`EMBEDDING_DIMENSIONS`.

## Banco e migrações

- `infra/postgres/0[1-3]-*.sql` só executam com volume vazio (`docker-entrypoint-initdb.d`). Mudança de schema nova vai em `infra/postgres/migrations/NNN_<nome>.sql`, idempotente (`IF NOT EXISTS`, `CREATE OR REPLACE`, `ON CONFLICT`, `DO` checando catálogo). `04-apply-migrations.sh` aplica todas em ordem lexical no init e via `make db-migrate` na stack no ar, a cada execução (sem tabela de controle). Ordem de upgrade: `.env` → `make build` → `make db-migrate` → `make up` → `make dags-sync`.
- Senhas de migração entram como variáveis `psql -v` (`vtx_dbt_password`, `vtx_bi_password`); `003` falha se vierem vazias.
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
- E2E (`scripts/test_e2e_stack.py`) cobre integração real; rode após mudar SQL, compose, DAG ou contrato HTTP. São 9 checagens e exigem `OPENAI_API_KEY` real; a 8 aceita documento curado ou parado no HITL (o LLM pode sinalizar); a 9 roda `rag_tenant_metrics`, exige linhas de `tenant_alpha` e `tenant_beta` em `analytics.tenant_document_metrics_daily` e prova que `vtx_bi` lê `analytics` e recebe permissão negada em `public.documents`. Aprovação e timeout do HITL não são cobertos.

## Git e entrega

- Conventional Commits com escopo, como no histórico: `perf(postgres): ...`, `test(e2e): ...`, `docs(release): ...`.
- CI roda em push/PR para `main`; mantenha `make ci` verde localmente antes de abrir PR.
- Fixe versões: `airflow/requirements.txt` com `==`; `api/pyproject.toml` com faixas `>=x,<major`.
- Dependabot (`.github/dependabot.yml`) abre PRs semanais (segunda) para pip em `api/` e `airflow/`, GitHub Actions e Dockerfiles, agrupando minor/patch. Bump em `airflow/requirements.txt` precisa caber nas `constraints-3.4.1`: o CI não constrói a imagem, então rode `make build` antes de aceitar. `apache/airflow` é ignorado de propósito; upgrade do Airflow é manual.
- Versões nas flags do README são sincronizadas por `scripts/update_readme_badges.py`, rodado pelo workflow `.github/workflows/readme-badges.yml` a cada push na `main` que mude Dockerfile, requirements, compose ou ci.yml. Flag nova com versão: adicione a fonte em `BADGES` no script; não edite o número à mão.
- Jenkins local (`Jenkinsfile`, `infra/jenkins/`, `make jenkins-up`, profile `ci`): espelha o CI chamando alvos do Makefile; comando novo de CI vai para o Makefile e é chamado pelo `ci.yml` e pelo `Jenkinsfile`, nunca duplicado só em um. Plugins, imagem, uv e Docker CLI com versão fixa. O socket Docker montado dá acesso de root ao host: nunca exponha a porta fora de `127.0.0.1`. O E2E fica fora do Jenkins (custo de API).
- Dívida a corrigir quando tocar: `api/src/vtx_rag_api.egg-info/` está versionado (deveria estar no `.gitignore`); versão da API diverge (`0.2.0` em `app.py`, `0.1.0` no `pyproject.toml`); `infra/minio/Dockerfile` clona o HEAD do MinIO (fixe uma tag para reprodutibilidade).

## Diretrizes de evolução (não implemente sem demanda)

- Ferramenta de migração (Alembic/sqitch) quando o schema começar a mudar com dados a preservar.
- Autenticação real (JWT/OIDC) derivando o tenant do token em vez de confiar em `X-Tenant-ID`. Hoje o header é confiável apenas atrás de um gateway autenticado.
- Pacote compartilhado para o SQL de índice se a duplicação crescer além desses dois pontos.
- Logs estruturados (JSON), métricas e tracing (OpenTelemetry) quando houver ambiente além do local.
- Rate limiting e circuit breaker nas chamadas OpenAI/Airflow quando houver tráfego real.
- Executor distribuído (Celery/K8s) no Airflow apenas se o volume de ingestão exceder o LocalExecutor.
- Não introduza microsserviços, Event Sourcing ou CQRS: o desenho atual (dois planos + Postgres único) é intencional.
