# Migração Airflow 2.10.4 → 3.4.1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rodar o plano offline em Airflow 3.4.1 com as mesmas duas DAGs, a API disparando ingestão via REST v2 com JWT e os 7 checks E2E verdes.

**Architecture:** Troca de imagem base e serviços do compose (`webserver` vira `api-server`; entram `dag-processor` e `triggerer`), imports das DAGs para `airflow.sdk`, auth via `FabAuthManager` e cliente REST da API migrado para `/auth/token` + `/api/v2`. Nenhuma regra de negócio muda.

**Tech Stack:** Apache Airflow 3.4.1 (LocalExecutor, provider `fab`), Docker Compose, httpx, pytest.

**Spec:** `docs/superpowers/specs/2026-12-12-airflow3-multiagent-enrichment-design.md`

## Global Constraints

- Airflow `3.4.1`, imagem `apache/airflow:3.4.1-python3.11`, instalação com `--constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt`.
- `airflow/requirements.txt` só com `==`; versões que o constraints fixa devem ser iguais às do constraints.
- Auth manager: `airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager`.
- Segredos só via `.env`; nenhum valor real no `.env.example`.
- Portas publicadas só em `127.0.0.1`.
- `make ci` verde ao fim de cada task; `make dags-sync` com zero import errors em toda task que toca DAG ou imagem.
- Migração do banco de metadados local: `make reset` antes de subir a stack 3.x (apaga volumes locais; documentar).

## Review Focus

1. Airflow fora do ar ao chamar `POST /v1/ingestion/trigger`: a API deve responder 502, não 500. Teste na Task 4.
2. Token JWT expirado entre chamadas: o cliente pede token novo a cada disparo, então nunca reutiliza token velho. Teste na Task 4.
3. `AIRFLOW_JWT_SECRET` ausente: cada processo geraria segredo próprio e tasks falhariam ao falar com a Execution API. `make env` gera o segredo. Verificação na Task 2.
4. Config de Airflow 2 que mudou de seção no 3 (`AIRFLOW__WEBSERVER__*`): stack sobe com avisos e comportamento errado. `airflow config lint` na Task 2.
5. Volume de metadados de 2.10 reaproveitado: `db migrate` tenta upgrade de versão maior. Documentar `make reset` na Task 5.

---

### Task 1: Imagem Airflow 3.4.1 com dependências alinhadas

**Files:**
- Modify: `airflow/Dockerfile`
- Modify: `airflow/requirements.txt`

**Interfaces:**
- Produces: imagem local com `airflow version` = `3.4.1` e provider `apache-airflow-providers-fab` instalado.

- [ ] **Step 1:** Trocar a base para `apache/airflow:3.4.1-python3.11` e instalar com `pip install --no-cache-dir "apache-airflow==3.4.1" -r /requirements.txt --constraint <URL do Global Constraints>`.
- [ ] **Step 2:** Adicionar `apache-airflow-providers-fab` em `requirements.txt` com a versão do arquivo de constraints; para `boto3`, `openai`, `psycopg2-binary` e qualquer outro pacote presente no constraints, usar exatamente a versão de lá. `pymupdf` e `pgvector` mantêm o pin se não constarem.
- [ ] **Step 3:** Verificar build e versão.
  Run: `docker compose build airflow-init && docker compose run --rm --no-deps airflow-init -c "airflow version && airflow providers list | grep -E 'fab|standard'"`
  Expected: `3.4.1` e duas linhas de provider (`fab`, `standard`).
- [ ] **Step 4:** Commit: `build(airflow): bump base image to 3.4.1 with constraints`.

### Task 2: Serviços do compose para Airflow 3

**Files:**
- Modify: `docker-compose.yml`
- Modify: `.env.example`
- Modify: `Makefile` (alvo `env`)

**Interfaces:**
- Consumes: imagem da Task 1.
- Produces: serviço `airflow-apiserver` em `http://airflow-apiserver:8080` (interno) e `127.0.0.1:${AIRFLOW_PORT}`; health em `/api/v2/monitor/health`.

- [ ] **Step 1:** No bloco comum do Airflow, adicionar: `AIRFLOW__CORE__AUTH_MANAGER` (valor do Global Constraints), `AIRFLOW__API_AUTH__JWT_SECRET: ${AIRFLOW_JWT_SECRET}`, `AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-apiserver:8080/execution/`. Renomear qualquer `AIRFLOW__WEBSERVER__*` para a seção que o Airflow 3 indicar.
- [ ] **Step 2:** Renomear `airflow-webserver` para `airflow-apiserver` (`container_name: vtx_airflow_apiserver`, `command: api-server`, healthcheck `curl --fail http://localhost:8080/api/v2/monitor/health`). Adicionar `airflow-dag-processor` (`command: dag-processor`) e `airflow-triggerer` (`command: triggerer`), ambos com o mesmo `depends_on` do scheduler e sem portas.
- [ ] **Step 3:** No serviço `api`, `AIRFLOW_API_URL: http://airflow-apiserver:8080`.
- [ ] **Step 4:** `.env.example`: `AIRFLOW_API_URL=http://127.0.0.1:8080` e `AIRFLOW_JWT_SECRET=replace-me`. No alvo `env` do Makefile, junto do `sed` do UID, substituir `replace-me` por `$$(openssl rand -hex 32)`.
- [ ] **Step 5:** Verificar config e saúde.
  Run: `make reset && make build up && docker compose exec airflow-scheduler airflow config lint && make ps && curl -fs http://127.0.0.1:8080/api/v2/monitor/health`
  Expected: `config lint` sem problemas; todos os serviços `healthy`/`running`; JSON de health com `metadatabase`, `scheduler`, `dag_processor` e `triggerer` healthy.
- [ ] **Step 6:** Commit: `build(compose): run Airflow 3 api-server, dag-processor and triggerer`.

### Task 3: DAGs no Task SDK

**Files:**
- Modify: `airflow/dags/rag_ingestion_dag.py`
- Modify: `airflow/dags/agent_memory_pruning_dag.py`

**Interfaces:**
- Produces: mesmas `dag_id`, params e tasks; só os imports mudam.

- [ ] **Step 1:** Trocar os três imports (`airflow.decorators`, `airflow.models.param`, `airflow.operators.python`) por `from airflow.sdk import Param, dag, get_current_context, task` nos dois arquivos.
- [ ] **Step 2:** Run: `make lint && make dags-sync`
  Expected: Ruff limpo; `list-import-errors` vazio; `airflow dags list` mostra `rag_minio_pgvector_ingestion` e `rag_agent_memory_pruning`. Se `airflow dags reserialize` não existir no 3.4.1, ajustar o alvo `dags-sync` do Makefile para o comando equivalente que `airflow dags --help` listar.
- [ ] **Step 3:** Run: `make seed && make dag-ingest TENANT=all MOCK=true` e acompanhar até `success` na UI ou com `docker compose exec airflow-scheduler airflow dags list-runs rag_minio_pgvector_ingestion`.
  Expected: run `success`, 2 documentos indexados no `summarize_run`.
- [ ] **Step 4:** Commit: `refactor(airflow): migrate DAG imports to airflow.sdk`.

### Task 4: Cliente REST da API em `/api/v2` com JWT

**Files:**
- Modify: `api/src/infrastructure/airflow_client.py`
- Modify: `api/src/infrastructure/config.py` (default `airflow_api_url = "http://airflow-apiserver:8080"`)
- Test: `api/tests/test_airflow_client.py` (novo)
- Test: `api/tests/test_agent_and_http.py`

**Interfaces:**
- Consumes: `api-server` da Task 2.
- Produces: `AirflowRestClient.__init__(http_client, api_url, username, password, dag_id)` inalterado (agora `api_url` é a base, sem `/api/v1`); `trigger_ingestion(tenant_id: str, mock_embeddings: bool = False) -> dict[str, Any]` com as mesmas chaves `dag_id`, `dag_run_id`, `state`.

- [ ] **Step 1: Testes que falham.** Fake de transporte injetado pelo construtor (`httpx.AsyncClient(transport=httpx.MockTransport(handler))`, handler escrito à mão que grava as requisições):

```python
async def test_trigger_ingestion_gets_token_then_posts_v2_dag_run():
    # handler: POST /auth/token -> {"access_token": "tok"}; POST /api/v2/dags/dag_x/dagRuns -> {"dag_run_id": "r1", "state": "queued"}
    result = await client.trigger_ingestion("tenant_alpha", mock_embeddings=True)
    assert [r.url.path for r in calls] == ["/auth/token", "/api/v2/dags/dag_x/dagRuns"]
    assert json.loads(calls[0].content) == {"username": "u", "password": "p"}
    assert calls[1].headers["Authorization"] == "Bearer tok"
    assert json.loads(calls[1].content) == {
        "logical_date": None,
        "conf": {"tenant_id": "tenant_alpha", "mock_embeddings": True},
    }
    assert result == {"dag_id": "dag_x", "dag_run_id": "r1", "state": "queued"}

async def test_trigger_ingestion_requests_fresh_token_each_call():
    await client.trigger_ingestion("t1"); await client.trigger_ingestion("t2")
    assert [r.url.path for r in calls].count("/auth/token") == 2

async def test_trigger_ingestion_raises_on_auth_failure():
    # handler: /auth/token -> 401
    with pytest.raises(httpx.HTTPStatusError):
        await client.trigger_ingestion("t1")
```

  Em `test_agent_and_http.py`: `test_ingestion_trigger_returns_502_when_airflow_unreachable`, com um fake cujo `trigger_ingestion` levanta `httpx.ConnectError("down")`, injetado em `app.state.airflow`; `assert resp.status_code == 502`.
- [ ] **Step 2:** Run: `cd api && pytest -v tests/test_airflow_client.py tests/test_agent_and_http.py`
  Expected: os 3 testes do cliente FALHAM (path `/dags/...` sem token); o de 502 já passa (rede de proteção).
- [ ] **Step 3:** Implementar: `_get_token()` faz `POST {api_url}/auth/token` com JSON de usuário e senha, `raise_for_status()` e retorna `access_token`; `trigger_ingestion` faz `POST {api_url}/api/v2/dags/{dag_id}/dagRuns` com `Authorization: Bearer`, corpo do teste e `timeout=15.0`. Remover `self._auth` (tupla de basic auth).
- [ ] **Step 4:** Run: `make ci`
  Expected: PASS.
- [ ] **Step 5:** Commit: `feat(api): trigger Airflow 3 DAG runs via REST v2 with JWT`.

### Task 5: E2E e documentação no Airflow 3

**Files:**
- Modify: `scripts/test_e2e_stack.py`
- Modify: `CLAUDE.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: Tasks 2 a 4.

- [ ] **Step 1:** No E2E, `airflow_url = f"http://127.0.0.1:{airflow_port}"`; função `get_airflow_token(client, airflow_url, user, password) -> str` (mesmo contrato da Task 4); `unpause_dag` vira `PATCH {airflow_url}/api/v2/dags/{dag_id}` com `{"is_paused": False}`; `wait_for_dag_run` lê `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}`; disparos do pruning com corpo `{"logical_date": None, "conf": {...}}`. Todas as chamadas com header Bearer em vez de `auth=`.
- [ ] **Step 2:** Run: `make reset && make build up && make dags-sync && make seed && make test-e2e`
  Expected: `ALL 7 E2E CHECKS PASSED!`.
- [ ] **Step 3:** `CLAUDE.md`: tabela de stack (`Airflow 3.4.1`, serviços `api-server`/`dag-processor`/`triggerer`, `FabAuthManager`), regra "DAGs importam só de `airflow.sdk`", `AIRFLOW_JWT_SECRET` na lista de segredos, nota "upgrade de volume 2.x exige `make reset`". `README.md`: mesma troca de versão e serviços, e URL de health.
- [ ] **Step 4:** Run: `make ci`
  Expected: PASS.
- [ ] **Step 5:** Commit: `test(e2e): run full-stack checks against Airflow 3 REST v2` e `docs(claude): document Airflow 3 stack`.
