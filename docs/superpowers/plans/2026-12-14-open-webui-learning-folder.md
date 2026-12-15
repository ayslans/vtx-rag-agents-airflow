# Open WebUI e Pasta de Aprendizado Configurável: Plano de Implementação

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Conversar com o agente RAG pelo Open WebUI, escolhendo a base de documentos (tenant) no seletor de modelo, com a pasta de arquivos de aprendizado definida por uma variável de ambiente.

**Architecture:** A v0.2.0 do WSL entra primeiro no repositório (Tarefa 1). A API ganha um adapter compatível com OpenAI em `interfaces/http/openai_compat.py` que traduz `model = "vtx-rag:<tenant>"` em tenant e reutiliza `RagAgentService.stream_chat`, convertendo eventos `token` em chunks `chat.completion.chunk`. A pasta de aprendizado vira `LEARNING_FILES_DIR` no host, montada só leitura no Airflow (ingestão) e na API (lista de tenants), sempre no caminho interno `KNOWLEDGE_DIR`.

**Tech Stack:** FastAPI, Pydantic v2, LangGraph, Airflow 2.10.4 TaskFlow, Docker Compose, Open WebUI (`ghcr.io/open-webui/open-webui:main`).

**Spec:** `docs/superpowers/specs/2026-12-14-open-webui-learning-folder.md`

## Global Constraints

- Imagem exatamente `ghcr.io/open-webui/open-webui:main`; dados em volume nomeado `open-webui-data`.
- Open WebUI fala com a API por `OPENAI_API_BASE_URL=http://api:8000/v1` e `OPENAI_API_KEY=${OPENAI_COMPAT_API_KEY}`; nunca recebe o `.env` inteiro (ele contém a chave real da OpenAI).
- Portas só em `127.0.0.1`. Open WebUI em `127.0.0.1:${OPEN_WEBUI_PORT:-3200}` (3000 e 3100 já são usadas por outra stack nesta máquina).
- Caminho interno da pasta: `KNOWLEDGE_DIR=/opt/airflow/conhecimento`, o mesmo em Airflow e API. Caminho no host: `LEARNING_FILES_DIR`, padrão `./conhecimento`.
- O prefixo lógico `file://conhecimento/` em `source_uri` não muda (mudar órfãos documentos já indexados).
- Nenhum endpoint existente muda de contrato; `make ci` verde ao fim de cada tarefa; tudo funciona em modo mock (`LLM_PROVIDER=mock`).
- Regras do `CLAUDE.md` valem integralmente (RLS, SQL parametrizado, estilo, testes com fakes).

## Review Focus

1. **Caminho do host inexistente:** o Docker cria um diretório vazio no lugar; a sincronização não pode apagar documentos já indexados. Teste em Tarefa 2 (`test_plan_reconciliation_skips_when_no_files`).
2. **Tarefas de fundo do Open WebUI** (título, tags, follow-ups, autocomplete) chamam `/v1/chat/completions` com o mesmo modelo e gravariam lixo na memória do agente. Desligadas por variável na Tarefa 5, com verificação manual.
3. **Modelo inválido ou desconhecido** (`gpt-4`, `vtx-rag:../x`, `vtx-rag:inexistente`) responde 404 sem chamar o agente. Teste em Tarefa 4.
4. **Chave ausente ou errada** responde 401; chave configurada vazia rejeita tudo. Teste em Tarefa 3.
5. **Falha do pipeline no meio do stream** (Ollama fora, timeout) termina com um chunk de erro legível e `data: [DONE]`, não com a conexão cortada. Teste em Tarefa 4.

---

### Task 1: Trazer a v0.2.0 do WSL para o repositório

**Files:**
- Modify (copiados do clone WSL): `.env.example`, `docker-compose.yml`, `airflow/plugins/rag_pipeline/{config,embeddings,repository}.py`, `api/src/application/{agent_graph,agent_service}.py`, `api/src/domain/ports.py`, `api/src/infrastructure/{airflow_client,config,embeddings}.py`, `api/src/interfaces/http/app.py`
- Create (não rastreados no clone): `airflow/dags/knowledge_folder_sync_dag.py`, `airflow/plugins/rag_pipeline/local_sync.py`, `airflow/tests/test_local_sync.py`, `conhecimento/local/boas_vindas_local.md`

**Interfaces:**
- Produces: `discover_local_knowledge(root_dir: str, default_tenant: str = "local", tenant_filter: str = "all") -> list[dict]`; `PipelineConfig.knowledge_dir`, `PipelineConfig.default_tenant`; DAG `rag_knowledge_folder_sync`; `AirflowRestClient.trigger_ingestion(tenant_id, mock_embeddings=False, dag_id=None)`; `Settings.active_provider`, `Settings.use_mock_llm`.

Caminhos: clone `~/vtx-rag-agents-airflow`; worktree visto do WSL `/mnt/c/Users/Ayslan/Desktop/vtx-rag-agents-airflow/.claude/worktrees/dev` (`$WT` abaixo). Rode tudo no WSL.

- [ ] **Step 1: Gerar o patch dos arquivos modificados e copiar os não rastreados**

```bash
cd ~/vtx-rag-agents-airflow
git diff --binary > /tmp/v020.patch
git ls-files --others --exclude-standard | grep -v __pycache__ | tar -cf /tmp/v020-new.tar -T -
```

Expected: `/tmp/v020-new.tar` lista exatamente os 4 arquivos de Create acima (`tar -tf /tmp/v020-new.tar`). Se houver outros, pare e pergunte.

- [ ] **Step 2: Aplicar no worktree**

```bash
cd $WT && git apply --check /tmp/v020.patch && git apply /tmp/v020.patch && tar -xf /tmp/v020-new.tar
```

Expected: sem erro. O clone base é `171f3a5`; o worktree está em `fac6060`, que só mudou `CLAUDE.md`, `.gitignore` e `api/pyproject.toml`, então o patch aplica limpo.

- [ ] **Step 3: Rodar CI local com o venv do clone**

```bash
cd $WT && ~/vtx-rag-agents-airflow/.venv/bin/ruff check --config api/pyproject.toml api airflow/plugins airflow/dags airflow/tests scripts \
  && (cd api && ~/vtx-rag-agents-airflow/.venv/bin/pytest -q) \
  && PYTHONPATH=airflow/plugins ~/vtx-rag-agents-airflow/.venv/bin/pytest -q airflow/tests
```

Expected: `All checks passed!`, testes da API e do Airflow passando. Falha de lint em código copiado: corrija com `ruff check --fix` e revise o diff.

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "feat(agent): add local knowledge folder sync with Ollama and agentic retrieval loop (v0.2.0)"
```

---

### Task 2: Pasta de aprendizado configurável e validada na ingestão

**Files:**
- Modify: `airflow/plugins/rag_pipeline/local_sync.py`, `airflow/dags/knowledge_folder_sync_dag.py`, `docker-compose.yml` (bloco `x-airflow-common.volumes`), `.env.example`, `Makefile`
- Test: `airflow/tests/test_local_sync.py`

**Interfaces:**
- Consumes: `discover_local_knowledge` (Tarefa 1).
- Produces: `check_knowledge_dir(root_dir: str) -> str | None`; `plan_reconciliation(docs: list[dict], tenant_filter: str) -> dict[str, list[str]]`; alvo `make dag-sync-folder TENANT=all MOCK=false`.

- [ ] **Step 1: Escrever os testes que falham** em `airflow/tests/test_local_sync.py`

```python
def test_check_knowledge_dir_reports_missing(tmp_path):
    assert "nao existe" in check_knowledge_dir(str(tmp_path / "ausente"))

def test_check_knowledge_dir_reports_file_instead_of_dir(tmp_path):
    f = tmp_path / "arquivo.md"; f.write_text("x", encoding="utf-8")
    assert "nao e um diretorio" in check_knowledge_dir(str(f))

def test_check_knowledge_dir_accepts_readable_dir(tmp_path):
    assert check_knowledge_dir(str(tmp_path)) is None

def test_plan_reconciliation_skips_when_no_files():
    assert plan_reconciliation([], tenant_filter="financeiro") == {}
    assert plan_reconciliation([], tenant_filter="all") == {}

def test_plan_reconciliation_groups_uris_and_keeps_filtered_tenant():
    docs = [{"tenant_id": "local", "source_uri": "file://conhecimento/a.md"}]
    assert plan_reconciliation(docs, tenant_filter="all") == {"local": ["file://conhecimento/a.md"]}
```

- [ ] **Step 2: Rodar e confirmar a falha**

Run: `PYTHONPATH=airflow/plugins .venv/bin/pytest -q airflow/tests/test_local_sync.py`
Expected: FAIL com `ImportError` de `check_knowledge_dir`.

- [ ] **Step 3: Implementar em `local_sync.py`**

- `check_knowledge_dir(root_dir)`: `None` quando ok; senão mensagem em português sem acento contendo o caminho e um destes trechos: `"nao existe"`, `"nao e um diretorio"`, `"sem permissao de leitura"` (via `os.access(path, os.R_OK | os.X_OK)`).
- `plan_reconciliation(docs, tenant_filter)`: retorna `{}` se `docs` vazio (proteção do Review Focus 1); senão agrupa `source_uri` por `tenant_id` e, com filtro diferente de `"all"`, garante a chave do tenant filtrado (comportamento atual do DAG, movido para cá).

- [ ] **Step 4: Usar no DAG `knowledge_folder_sync_dag.py`**

- `scan_knowledge_folder`: se `check_knowledge_dir(cfg.knowledge_dir)` retornar mensagem, `raise AirflowFailException(msg)` (de `airflow.exceptions`, falha sem retries). Se `docs` vier vazio, `logger.warning("Pasta de aprendizado %s sem arquivos suportados (%s)", cfg.knowledge_dir, ", ".join(LOCAL_SUPPORTED_EXTENSIONS))`.
- `reconcile_deleted_files`: troca o agrupamento inline por `plan_reconciliation(docs, tenant_filter)`; com resultado vazio, `logger.warning` dizendo que a reconciliação foi ignorada.

- [ ] **Step 5: Tornar o caminho configurável**

- `docker-compose.yml`, em `x-airflow-common.volumes`: `- ${LEARNING_FILES_DIR:-./conhecimento}:/opt/airflow/conhecimento:ro` no lugar de `./conhecimento:/opt/airflow/conhecimento:ro`.
- `.env.example`, no bloco Local Intelligence: `LEARNING_FILES_DIR=./conhecimento` com comentário de uma linha: caminho no host (absoluto ou relativo à raiz, estilo Linux/WSL, ex. `/home/user/docs`); cada subpasta vira um tenant e arquivos na raiz vão para `DEFAULT_TENANT`. Comentário em `KNOWLEDGE_DIR`: caminho interno, não altere.
- `Makefile`: alvo `dag-sync-folder` (com `## Dispara a sincronizacao da pasta de aprendizado (ex: make dag-sync-folder TENANT=local)`) espelhando `dag-ingest`, com `rag_knowledge_folder_sync` e `--conf '{"tenant_id": "$(TENANT)", "mock_embeddings": $(MOCK)}'`; acrescente ao `.PHONY`.

- [ ] **Step 6: Verificar**

Run: `make ci` e `docker compose config | grep conhecimento`
Expected: tudo verde; o mount aparece resolvido para o caminho do `.env` (ou `./conhecimento`).

- [ ] **Step 7: Commit**

```bash
git add airflow/ docker-compose.yml .env.example Makefile
git commit -m "feat(airflow): make learning folder path configurable and guard sync against missing folders"
```

---

### Task 3: Lista de tenants, autenticação e `GET /v1/models`

**Files:**
- Create: `api/src/infrastructure/knowledge_tenants.py`, `api/src/interfaces/http/deps.py`, `api/src/interfaces/http/openai_compat.py`
- Modify: `api/src/infrastructure/config.py`, `api/src/interfaces/http/app.py`
- Test: `api/tests/test_openai_compat.py`

**Interfaces:**
- Produces:
  - `TENANT_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")` e `list_tenants(knowledge_dir: str, default_tenant: str) -> list[str]` em `knowledge_tenants.py`.
  - `Settings.knowledge_dir: str = "/opt/airflow/conhecimento"`, `Settings.default_tenant: str = "local"`, `Settings.openai_compat_api_key: str = ""`.
  - `deps.py`: `get_settings(request) -> Settings`, `get_agent_service(request) -> RagAgentService`, `require_tenant(...)` (movidos de `app.py`; `app.py` os reimporta, então `from interfaces.http.app import get_agent_service` dos testes atuais continua valendo).
  - `openai_compat.py`: `router = APIRouter(prefix="/v1")`, `MODEL_PREFIX = "vtx-rag:"`, `require_api_key(authorization: str | None = Header(None), settings = Depends(get_settings)) -> None`.

- [ ] **Step 1: Escrever os testes que falham** em `api/tests/test_openai_compat.py`

Fixture `compat_client(tmp_path)`: cria `tmp_path/"financeiro"`, `tmp_path/".oculta"`, `tmp_path/"nome invalido"`; monta `service, repo, _ = _build_service()` (importado de `test_agent_and_http`); sobrescreve `get_settings` com `Settings(knowledge_dir=str(tmp_path), default_tenant="local", openai_compat_api_key="k-test")` e `get_agent_service` com `service`; entrega um `httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")` com `client.service = service` e `client.repo = repo` para as asserções; limpa `app.dependency_overrides` no fim.

```python
def test_list_tenants_includes_default_and_valid_subfolders(tmp_path):
    (tmp_path / "financeiro").mkdir(); (tmp_path / ".oculta").mkdir(); (tmp_path / "nome invalido").mkdir()
    assert list_tenants(str(tmp_path), "local") == ["financeiro", "local"]

def test_list_tenants_missing_dir_returns_default_only(tmp_path):
    assert list_tenants(str(tmp_path / "ausente"), "local") == ["local"]

async def test_models_requires_bearer_key(compat_client):
    assert (await compat_client.get("/v1/models")).status_code == 401
    bad = await compat_client.get("/v1/models", headers={"Authorization": "Bearer errada"})
    assert bad.status_code == 401

async def test_empty_configured_key_rejects_everything(...):
    # Settings(openai_compat_api_key="") + header "Bearer " -> 401

async def test_models_lists_one_model_per_tenant(compat_client):
    resp = await compat_client.get("/v1/models", headers={"Authorization": "Bearer k-test"})
    body = resp.json()
    assert body["object"] == "list"
    assert [m["id"] for m in body["data"]] == ["vtx-rag:financeiro", "vtx-rag:local"]
    assert all(m["object"] == "model" and m["owned_by"] == "vtx" for m in body["data"])
```

- [ ] **Step 2: Rodar e confirmar a falha**

Run: `cd api && ../.venv/bin/pytest -q tests/test_openai_compat.py`
Expected: FAIL com `ImportError`.

- [ ] **Step 3: Implementar**

- `list_tenants`: `default_tenant` mais nomes de subpastas diretas que casam com `TENANT_ID_PATTERN` e não começam com `.`; únicos e ordenados; diretório ausente vira `[default_tenant]` com `logger.warning` citando o caminho.
- `require_api_key`: 401 (`detail="Invalid API key"`) se a chave configurada for vazia ou se `Authorization` não for `Bearer <chave>`; compare com `secrets.compare_digest`.
- `GET /v1/models` com `dependencies=[Depends(require_api_key)]`: `tenants = await asyncio.to_thread(list_tenants, settings.knowledge_dir, settings.default_tenant)`; resposta `{"object": "list", "data": [{"id": f"{MODEL_PREFIX}{t}", "object": "model", "created": 0, "owned_by": "vtx"}]}`.
- `app.py`: `app.include_router(openai_compat.router)`; troca as definições locais pelos imports de `deps.py`.

- [ ] **Step 4: Rodar**

Run: `make ci`
Expected: verde, incluindo os testes antigos de `test_agent_and_http.py`.

- [ ] **Step 5: Commit**

```bash
git add api/
git commit -m "feat(api): add OpenAI-compatible model listing with one model per tenant"
```

---

### Task 4: `POST /v1/chat/completions` com stream e resposta síncrona

**Files:**
- Modify: `api/src/interfaces/http/openai_compat.py`, `api/src/interfaces/http/schemas.py`
- Test: `api/tests/test_openai_compat.py`

**Interfaces:**
- Consumes: `RagAgentService.stream_chat(tenant_id, message, top_k=5, thread_id=None) -> AsyncGenerator[AgentStreamEvent]`; `list_tenants`, `require_api_key`, `MODEL_PREFIX` (Tarefa 3).
- Produces: `ChatCompletionMessage(role: str, content: str | list[dict[str, Any]])`, `ChatCompletionRequest(model: str = Field(max_length=128), messages: list[ChatCompletionMessage] = Field(min_length=1, max_length=200), stream: bool = False)` em `schemas.py`; `last_user_text(messages: list[ChatCompletionMessage]) -> str | None`.

- [ ] **Step 1: Escrever os testes que falham**

```python
AUTH = {"Authorization": "Bearer k-test"}

async def test_chat_completion_sync_returns_openai_shape(compat_client):
    resp = await compat_client.post("/v1/chat/completions", headers=AUTH,
        json={"model": "vtx-rag:local", "messages": [{"role": "user", "content": "Explique o pipeline"}]})
    body = resp.json()
    assert resp.status_code == 200 and body["object"] == "chat.completion"
    assert body["model"] == "vtx-rag:local"
    assert body["choices"][0]["message"]["role"] == "assistant"
    assert "arquitetura_rag.pdf" in body["choices"][0]["message"]["content"]
    assert body["choices"][0]["finish_reason"] == "stop"

async def test_chat_completion_stream_emits_chunks_and_done(compat_client):
    resp = await compat_client.post(..., json={..., "stream": True})
    assert resp.headers["content-type"].startswith("text/event-stream")
    lines = [l for l in resp.text.splitlines() if l.startswith("data: ")]
    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(l[6:]) for l in lines[:-1]]
    assert all(c["object"] == "chat.completion.chunk" for c in chunks)
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"
    assert "arquitetura_rag.pdf" in "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)

@pytest.mark.parametrize("model", ["gpt-4", "vtx-rag:../x", "vtx-rag:inexistente"])
async def test_unknown_model_returns_404_without_calling_agent(compat_client, model): ...
    # 404; o _FakeSearchRepo do serviço injetado continua com last_tenant None

async def test_tenant_comes_from_model_and_reaches_search(compat_client): ...
    # model "vtx-rag:financeiro" -> repo.last_tenant == "financeiro"

async def test_uses_last_user_message_and_text_parts(compat_client): ...
    # messages: system, user "antiga", assistant, user [{"type":"text","text":"Explique o pipeline"},{"type":"image_url",...}] -> 200

async def test_no_user_message_or_too_long_returns_400(compat_client): ...
    # só "system" -> 400; user com 2001 caracteres -> 400

async def test_chat_id_header_scopes_thread_memory(compat_client): ...
    # duas chamadas com header X-OpenWebUI-Chat-Id: "chat-1" ->
    # service.get_thread_history("local", "chat-1") tem 4 mensagens

async def test_stream_error_ends_with_error_chunk_and_done(compat_client): ...
    # override de get_agent_service com fake cujo stream_chat levanta RuntimeError("ollama fora")
    # apos um token; ultimo chunk de conteudo contem "ollama fora"; ultima linha "data: [DONE]"
```

- [ ] **Step 2: Rodar e confirmar a falha**

Run: `cd api && ../.venv/bin/pytest -q tests/test_openai_compat.py -k chat`
Expected: FAIL com 404/405 na rota.

- [ ] **Step 3: Implementar a rota**

- Tenant: `model` precisa começar com `MODEL_PREFIX` e o resto estar em `list_tenants(...)`; senão 404 `detail="Unknown model"`.
- Mensagem: `last_user_text` pega a última com `role == "user"`; `content` em lista junta os itens `type == "text"` com espaço. `None`/vazio dá 400; acima de 2000 caracteres (limite do `ChatRequest` existente) dá 400 com o limite no `detail`.
- `thread_id`: header `X-OpenWebUI-Chat-Id` (`Header(None, alias="X-OpenWebUI-Chat-Id")`), usado só se casar com `^[A-Za-z0-9-]{1,128}$`; senão `None`. Comentário `# shortcut: sem chat id cada pergunta abre thread nova (sem memoria), exige ENABLE_FORWARD_USER_INFO_HEADERS no Open WebUI`.
- Só eventos `token` viram conteúdo; `status`, `sources`, `tool_result` e `done` são ignorados (o sintetizador já cita arquivo e página no texto).
- Stream: `StreamingResponse(media_type="text/event-stream")`; cada token vira `data: {"id", "object": "chat.completion.chunk", "created", "model", "choices": [{"index": 0, "delta": {"content": token}, "finish_reason": None}]}`; primeiro chunk com `delta.role = "assistant"`; final com `delta = {}` e `finish_reason: "stop"`; depois `data: [DONE]`. Exceção do serviço: chunk de conteúdo `"\n\n[erro do pipeline: <msg>]"`, chunk final e `[DONE]`.
- Síncrono: junta os tokens e devolve `{"id": f"chatcmpl-{uuid4().hex}", "object": "chat.completion", "created": int(time.time()), "model": body.model, "choices": [{"index": 0, "message": {"role": "assistant", "content": texto}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}}`; exceção do serviço vira 502 com `raise ... from exc`.
- Tokens chegam como `palavra + " "`: aplique `rstrip()` só no texto final do modo síncrono.

- [ ] **Step 4: Rodar**

Run: `make ci`
Expected: verde.

- [ ] **Step 5: Commit**

```bash
git add api/
git commit -m "feat(api): add OpenAI-compatible chat completions adapter over the RAG agent"
```

---

### Task 5: Serviço Open WebUI, mount na API e documentação

**Files:**
- Modify: `docker-compose.yml`, `.env.example`, `README.md`, `CLAUDE.md`

**Interfaces:**
- Consumes: `/v1/models` e `/v1/chat/completions` (Tarefas 3 e 4); `LEARNING_FILES_DIR` (Tarefa 2).

- [ ] **Step 1: Compose**

- Serviço `api`: volume `- ${LEARNING_FILES_DIR:-./conhecimento}:/opt/airflow/conhecimento:ro` e `environment.OPENAI_COMPAT_API_KEY: ${OPENAI_COMPAT_API_KEY:-}`.
- Novo serviço `open-webui`: `image: ghcr.io/open-webui/open-webui:main`, `container_name: vtx_open_webui`, `restart: unless-stopped`, `ports: ["127.0.0.1:${OPEN_WEBUI_PORT:-3200}:8080"]`, `volumes: [open-webui-data:/app/backend/data]`, `depends_on: {api: {condition: service_healthy}}`, `environment` explícito (sem `env_file`):
  `OPENAI_API_BASE_URL: http://api:8000/v1`, `OPENAI_API_KEY: ${OPENAI_COMPAT_API_KEY}`, `ENABLE_OLLAMA_API: "false"`, `ENABLE_FORWARD_USER_INFO_HEADERS: "true"`, `WEBUI_SECRET_KEY: ${WEBUI_SECRET_KEY}`, `ENABLE_TITLE_GENERATION: "false"`, `ENABLE_TAGS_GENERATION: "false"`, `ENABLE_FOLLOW_UP_GENERATION: "false"`, `ENABLE_AUTOCOMPLETE_GENERATION: "false"`.
- `volumes:` raiz ganha `open-webui-data:`. Rede: a rede padrão do compose já é compartilhada por todos os serviços; não crie outra.

- [ ] **Step 2: `.env.example`**, bloco novo `# === Open WebUI (chat) ===`: `OPENAI_COMPAT_API_KEY=vtx-openwebui-change-me`, `WEBUI_SECRET_KEY=change-me-long-random`, `OPEN_WEBUI_PORT=3200`, cada um com comentário de uma linha.

- [ ] **Step 3: Verificar a stack** (no WSL, subindo a partir do worktree com o nome de projeto da stack atual, para reaproveitar volumes e não colidir com os `container_name` fixos)

```bash
cp ~/vtx-rag-agents-airflow/.env $WT/.env   # gitignored; acrescente as 3 variaveis novas do .env.example
cd $WT && export COMPOSE_PROJECT_NAME=vtx-rag-agents-airflow
docker compose config --quiet && docker compose up -d --build api open-webui airflow-scheduler airflow-webserver
docker compose exec api curl -sf -H "Authorization: Bearer $OPENAI_COMPAT_API_KEY" http://127.0.0.1:8000/v1/models
docker compose exec open-webui curl -sf -o /dev/null -w "%{http_code}\n" http://api:8000/health
```

Expected: JSON com `vtx-rag:local`; `200`. Depois, em `http://127.0.0.1:3200`: crie a conta admin, escolha `vtx-rag:local`, pergunte "Qual o SLA de sincronizacao da pasta conhecimento?" e confirme resposta citando `boas_vindas_local.md`. Em Admin > Settings > Interface, confirme geração de título e tags desligadas, e nos logs da API (`docker compose logs api | grep chat/completions`) uma única chamada por pergunta.

- [ ] **Step 4: Documentação**

- `README.md`: linha na tabela de serviços (`Open WebUI | http://127.0.0.1:3200 | conta criada no primeiro acesso`), duas linhas na tabela da API (`GET /v1/models`, `POST /v1/chat/completions`, autenticadas por `Bearer OPENAI_COMPAT_API_KEY`), e uma subseção curta "Pasta de aprendizado": `LEARNING_FILES_DIR`, regra subpasta = tenant = modelo `vtx-rag:<tenant>`, sincronização a cada 5 min e `make dag-sync-folder`.
- `CLAUDE.md`: na regra "Todo endpoint novo exige `Depends(require_tenant)`", registrar a exceção: as rotas OpenAI-compat derivam o tenant do `model` validado contra `list_tenants` e exigem `require_api_key`; nos fluxos, citar `rag_knowledge_folder_sync` e o adapter.

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yml .env.example README.md CLAUDE.md
git commit -m "feat(compose): add Open WebUI chat wired to the OpenAI-compatible adapter"
```

---

## Fora do escopo (decidido)

- Endpoint HTTP novo para reindexar: o pedido o marca como opcional; ficam `make dag-sync-folder` e o próprio agente (que já dispara a DAG quando a pergunta fala em sincronizar a pasta).
- Mostrar `sources` como bloco separado no Open WebUI: o texto sintetizado já cita arquivo e página.
- Otimizações para CPU do fim do PDF (1 chamada ao LLM, 1 worker no webserver, `qwen2.5:1.5b`): tarefa separada; sem elas o chat pelo Open WebUI herda a lentidão atual.
