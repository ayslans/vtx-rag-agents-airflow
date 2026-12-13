# Enriquecimento multiagente com HITL Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Pré-requisito:** `docs/superpowers/plans/2026-12-12-airflow3-migration.md` concluído (Airflow 3.4.1 no ar, E2E 7/7).

**Goal:** Depois de cada ingestão, três agentes (resumo, tópicos, revisão) enriquecem cada documento novo; documentos com risco passam por aprovação humana antes de o enriquecimento ser gravado em `documents.metadata.enrichment`.

**Architecture:** A DAG de ingestão emite o Asset `rag_indexed_documents` com os documentos indexados. A nova DAG `rag_document_enrichment` é agendada por esse Asset, mapeia os agentes por documento em paralelo, une os resultados, publica direto os seguros e manda os sinalizados para um `HITLOperator` mapeado. Toda a lógica fica em `rag_pipeline/enrichment.py`, sem importar `airflow`; a DAG só faz a fiação.

**Tech Stack:** Airflow 3.4.1 (Task SDK, Assets, `HITLOperator`), SDK `openai` já instalado com saída estruturada Pydantic, psycopg2, pytest.

**Spec:** `docs/superpowers/specs/2026-12-12-airflow3-multiagent-enrichment-design.md`

## Global Constraints

- Nome do Asset: `rag_indexed_documents`, constante `INDEXED_DOCUMENTS_ASSET` em `airflow/plugins/rag_pipeline/config.py`.
- Payload do Asset: `{"documents": [{"tenant_id": str, "doc_id": str}], "mock": bool}`.
- Revisão humana quando `contains_pii or confidence < 0.6`.
- Opções do HITL: `["Publicar", "Descartar"]`, default `["Descartar"]`, `response_timeout=timedelta(hours=24)`.
- `ENRICHMENT_MODEL` default `gpt-4o-mini`; `ENRICHMENT_MAX_CHARS` default `12000`.
- Mock: mesma regra do `BatchEmbedder` (sem chave ou prefixo `sk-proj-replace`, ou `mock=True`). Confiança mock fixa `0.9`; PII mock = regex de e-mail `[\w.+-]+@[\w-]+\.[\w.]+` ou CPF `\d{3}\.\d{3}\.\d{3}-\d{2}`.
- Resumo com no máximo 280 caracteres; no máximo 5 tópicos; confiança limitada a `[0.0, 1.0]`.
- `rag_pipeline/enrichment.py` e `repository.py` não importam `airflow` (o CI roda `airflow/tests` sem Airflow).
- Todo SQL novo: `set_config('app.current_tenant', ...)` primeiro e `WHERE tenant_id = %s` explícito.
- Strings de produto e logs em português sem acento.

## Review Focus

1. Documento substituído ou apagado entre a ingestão e o enriquecimento (reupload troca o `doc_id`): texto vazio, item descartado antes dos agentes (Task 4), sem chamada ao LLM; se sumir depois, `save_enrichment` retorna `False` com log, sem falhar a run. Testes nas Tasks 1 e 2.
2. O mesmo documento em mais de um evento de Asset (eventos agrupados ou retry da ingestão): processado uma vez. Teste na Task 1.
3. LLM devolvendo mais de 5 tópicos, resumo longo ou confiança fora de `[0, 1]`: normalizado no merge, sem falha de validação. Teste na Task 1.
4. `doc_id` de um tenant com `tenant_id` de outro: nenhuma linha lida ou alterada. Teste na Task 2.
5. HITL expirado ou resposta sem `chosen_options`: tratado como "Descartar". Teste na Task 1.
6. DAG nova pausada por padrão no Airflow 3: eventos de Asset não disparariam nada. `is_paused_upon_creation=False`, verificado no E2E da Task 5.

---

### Task 1: Agentes e regras puras de enriquecimento

**Files:**
- Modify: `airflow/plugins/rag_pipeline/config.py`
- Create: `airflow/plugins/rag_pipeline/enrichment.py`
- Test: `airflow/tests/test_enrichment.py`

**Interfaces:**
- Produces (`config.py`): `INDEXED_DOCUMENTS_ASSET = "rag_indexed_documents"`; `PipelineConfig.enrichment_model: str = "gpt-4o-mini"`, `PipelineConfig.enrichment_max_chars: int = 12000`, lidos de `ENRICHMENT_MODEL` / `ENRICHMENT_MAX_CHARS` em `from_env`.
- Produces (`enrichment.py`):
  - `class DocumentSummary(BaseModel): summary: str`
  - `class DocumentTopics(BaseModel): topics: list[str]`
  - `class QualityReview(BaseModel): contains_pii: bool; confidence: float; notes: str`
  - `class EnrichmentAgents: __init__(self, api_key: str, model: str, max_chars: int = 12000, mock: bool = False, client: Any | None = None)`; `is_mock -> bool`; `summarize(text: str) -> DocumentSummary`; `classify(text: str) -> DocumentTopics`; `review(text: str) -> QualityReview`
  - `needs_human_review(review: dict) -> bool`
  - `merge_enrichment(doc: dict, summary: dict, topics: dict, review: dict, model_label: str) -> dict` com chaves `tenant_id`, `doc_id`, `needs_review`, `enrichment` (`{"summary", "topics", "review", "model"}`)
  - `build_indexed_event(results: list[dict], mock: bool) -> dict` (payload do Asset a partir dos resultados de `ingest_document`, só `status == "indexed"`)
  - `flatten_asset_extras(extras: list[dict]) -> list[dict]` (une `documents` de todos os eventos, sem duplicar `(tenant_id, doc_id)`, preservando a ordem; cada item ganha `mock` do seu evento)
  - `partition_by_review(items: list[dict]) -> dict` com chaves `auto` e `review`
  - `build_review_request(item: dict) -> dict` com chaves `subject` e `body` (texto em português sem acento com tenant, doc_id, resumo, tópicos e notas da revisão)
  - `is_publish_decision(hitl_output: dict | None) -> bool`

- [ ] **Step 1: Testes que falham** em `airflow/tests/test_enrichment.py`, com um `_FakeOpenAI` escrito à mão que expõe `chat.completions.parse(**kwargs)`, grava `kwargs` e retorna um objeto com `.choices[0].message.parsed`:

```python
def test_agents_are_mock_without_real_key():
    assert EnrichmentAgents(api_key="sk-proj-replace-me", model="m").is_mock

def test_mock_summary_is_deterministic_and_capped():
    a = EnrichmentAgents(api_key="", model="m")
    text = "palavra " * 200
    assert a.summarize(text) == a.summarize(text)
    assert len(a.summarize(text).summary) <= 280

def test_mock_topics_are_top_five_frequent_words():
    a = EnrichmentAgents(api_key="", model="m")
    # regra: palavras com 5+ letras, minusculas, ordem (-contagem, palavra)
    text = "Tenant tenant tenant tenant airflow airflow airflow pgvector pgvector hybrid chunk de de de"
    assert a.classify(text).topics == ["tenant", "airflow", "pgvector", "chunk", "hybrid"]

def test_mock_review_flags_email_and_cpf():
    a = EnrichmentAgents(api_key="", model="m")
    assert a.review("contato: ana@exemplo.com").contains_pii
    assert a.review("CPF 123.456.789-09").contains_pii
    assert not a.review("texto sem dados pessoais").contains_pii
    assert a.review("qualquer").confidence == 0.9

def test_empty_text_never_calls_llm():
    fake = _FakeOpenAI(parsed=DocumentSummary(summary="x"))
    a = EnrichmentAgents(api_key="sk-real", model="m", client=fake)
    assert a.summarize("").summary == ""
    assert a.classify("").topics == []
    assert a.review("").confidence == 0.0
    assert fake.calls == []

def test_real_path_truncates_text_and_requests_structured_output():
    fake = _FakeOpenAI(parsed=DocumentTopics(topics=["a"]))
    a = EnrichmentAgents(api_key="sk-real", model="gpt-x", max_chars=10, client=fake)
    a.classify("0123456789ABCDEF")
    call = fake.calls[0]
    assert call["model"] == "gpt-x"
    assert call["response_format"] is DocumentTopics
    assert "0123456789" in call["messages"][-1]["content"]
    assert "A" not in call["messages"][-1]["content"]

def test_needs_human_review_thresholds():
    assert needs_human_review({"contains_pii": True, "confidence": 1.0})
    assert needs_human_review({"contains_pii": False, "confidence": 0.59})
    assert not needs_human_review({"contains_pii": False, "confidence": 0.6})

def test_merge_normalizes_llm_output():
    out = merge_enrichment(
        {"tenant_id": "t", "doc_id": "d"},
        {"summary": "s" * 500},
        {"topics": list("abcdefg")},
        {"contains_pii": False, "confidence": 1.7, "notes": ""},
        "gpt-x",
    )
    assert len(out["enrichment"]["summary"]) == 280
    assert out["enrichment"]["topics"] == list("abcde")
    assert out["enrichment"]["review"]["confidence"] == 1.0
    assert out["needs_review"] is False and out["tenant_id"] == "t" and out["doc_id"] == "d"

def test_build_indexed_event_keeps_only_indexed():
    results = [
        {"tenant_id": "t1", "status": "indexed", "doc_id": "d1", "key": "k", "chunks": 3},
        {"tenant_id": "t1", "status": "skipped", "key": "k2", "chunks": 0},
    ]
    assert build_indexed_event(results, mock=True) == {"documents": [{"tenant_id": "t1", "doc_id": "d1"}], "mock": True}

def test_flatten_asset_extras_dedupes_across_events():
    e1 = {"documents": [{"tenant_id": "t", "doc_id": "d1"}], "mock": True}
    e2 = {"documents": [{"tenant_id": "t", "doc_id": "d1"}, {"tenant_id": "t", "doc_id": "d2"}], "mock": False}
    assert flatten_asset_extras([e1, e2]) == [
        {"tenant_id": "t", "doc_id": "d1", "mock": True},
        {"tenant_id": "t", "doc_id": "d2", "mock": False},
    ]
    assert flatten_asset_extras([{}]) == []

def test_partition_by_review():
    items = [{"doc_id": "a", "needs_review": False}, {"doc_id": "b", "needs_review": True}]
    assert partition_by_review(items) == {"auto": [items[0]], "review": [items[1]]}

def test_is_publish_decision_defaults_to_discard():
    assert is_publish_decision({"chosen_options": ["Publicar"]})
    assert not is_publish_decision({"chosen_options": ["Descartar"]})
    assert not is_publish_decision({})
    assert not is_publish_decision(None)
```

- [ ] **Step 2:** Run: `PYTHONPATH=airflow/plugins pytest -v airflow/tests/test_enrichment.py`
  Expected: FAIL, `ModuleNotFoundError: rag_pipeline.enrichment`.
- [ ] **Step 3:** Implementar `config.py` e `enrichment.py` conforme Interfaces. Caminho real: `client.chat.completions.parse(model=..., messages=[system, user], response_format=<Model>)` e `.choices[0].message.parsed`; se a versão do `openai` fixada pelo constraints não tiver `chat.completions.parse`, use `client.beta.chat.completions.parse` e ajuste o fake. `client` default `None if mock else OpenAI(api_key=api_key)` (mesmo padrão de `BatchEmbedder`). Prompts de sistema em português, um por agente, como constantes do módulo.
- [ ] **Step 4:** Run: `make ci`
  Expected: PASS.
- [ ] **Step 5:** Commit: `feat(airflow): add enrichment agents and pure review rules`.

### Task 2: Leitura de texto e gravação do enriquecimento no repositório

**Files:**
- Modify: `airflow/plugins/rag_pipeline/repository.py`
- Test: `airflow/tests/test_pipeline_units.py`

**Interfaces:**
- Produces: `VectorRepository.__init__(self, db_url: str, connect_fn: Callable = psycopg2.connect)`; `fetch_document_text(tenant_id: str, doc_id: str, max_chars: int) -> str`; `save_enrichment(tenant_id: str, doc_id: str, enrichment: dict) -> bool`.

- [ ] **Step 1: Testes que falham**, com `_FakeConnection`/`_FakeCursor` escritos à mão que gravam `(sql, params)`, suportam `with conn, conn.cursor()`, `fetchone()` e `rowcount`:

```python
def test_fetch_document_text_sets_tenant_then_filters_by_tenant():
    repo = VectorRepository("postgresql://x", connect_fn=lambda _: fake_conn)  # fetchone -> ("abcdef",)
    assert repo.fetch_document_text("tenant_a", "doc-1", max_chars=3) == "abc"
    (sql0, p0), (sql1, p1) = cursor.executed
    assert "set_config('app.current_tenant'" in sql0 and p0 == ("tenant_a",)
    assert "tenant_id = %s" in sql1 and "document_id = %s" in sql1 and p1[:2] == ("tenant_a", "doc-1")

def test_fetch_document_text_returns_empty_when_document_missing():
    # fetchone -> (None,)
    assert repo.fetch_document_text("tenant_a", "gone", max_chars=100) == ""

def test_save_enrichment_merges_jsonb_scoped_by_tenant():
    # rowcount = 1
    assert repo.save_enrichment("tenant_a", "doc-1", {"summary": "s"}) is True
    sql, params = cursor.executed[-1]
    assert "metadata || jsonb_build_object('enrichment'" in sql and "tenant_id = %s" in sql
    assert json.loads(params[0]) == {"summary": "s"} and params[1:] == ("tenant_a", "doc-1")

def test_save_enrichment_returns_false_when_no_row_matches():
    # rowcount = 0
    assert repo.save_enrichment("tenant_b", "doc-of-tenant-a", {}) is False
```

- [ ] **Step 2:** Run: `PYTHONPATH=airflow/plugins pytest -v airflow/tests/test_pipeline_units.py`
  Expected: os 4 testes novos FALHAM; os antigos passam.
- [ ] **Step 3:** Implementar. `_transaction` usa `self._connect(self._db_url)`. Leitura: `SELECT string_agg(content, E'\n' ORDER BY chunk_index) FROM document_chunks WHERE tenant_id = %s AND document_id = %s`, truncar em Python com `[:max_chars]`, `None` vira `""`. Escrita: `UPDATE documents SET metadata = metadata || jsonb_build_object('enrichment', %s::jsonb) WHERE tenant_id = %s AND id = %s`, retorno `cur.rowcount == 1`.
- [ ] **Step 4:** Run: `make ci`
  Expected: PASS.
- [ ] **Step 5:** Commit: `feat(airflow): read document text and persist enrichment per tenant`.

### Task 3: Ingestão emite o Asset

**Files:**
- Modify: `airflow/dags/rag_ingestion_dag.py`

**Interfaces:**
- Consumes: `INDEXED_DOCUMENTS_ASSET`, `build_indexed_event` (Task 1).
- Produces: evento de Asset `rag_indexed_documents` com o payload do Global Constraints a cada run bem-sucedida.

- [ ] **Step 1:** Definir `INDEXED_DOCUMENTS = Asset(name=INDEXED_DOCUMENTS_ASSET)` no módulo da DAG (`from airflow.sdk import Asset`). `summarize_run` vira `@task(outlets=[INDEXED_DOCUMENTS])` e, antes de retornar, faz `ctx["outlet_events"][INDEXED_DOCUMENTS].extra = build_indexed_event(results, bool(ctx["params"]["mock_embeddings"]))`.
- [ ] **Step 2:** Run: `make lint && make dags-sync && make dag-ingest TENANT=all MOCK=true`, depois `curl -fs -H "Authorization: Bearer <token>" "http://127.0.0.1:8080/api/v2/assets/events?name_pattern=rag_indexed_documents"` (token via `/auth/token`).
  Expected: zero import errors; run `success`; evento com `extra.documents` listando os documentos indexados (lista vazia se todos foram `skipped`).
- [ ] **Step 3:** Commit: `feat(airflow): emit rag_indexed_documents asset after ingestion`.

### Task 4: DAG `rag_document_enrichment`

**Files:**
- Create: `airflow/dags/rag_enrichment_dag.py`

**Interfaces:**
- Consumes: Tasks 1 a 3. `from airflow.providers.standard.operators.hitl import HITLOperator` (verificar o caminho no Step 1).
- Produces: DAG `rag_document_enrichment`.

- [ ] **Step 1:** Verificar o import: `docker compose exec airflow-scheduler python -c "from airflow.providers.standard.operators.hitl import HITLOperator; print('ok')"`. Expected: `ok`. Se falhar, achar o módulo com `python -c "import airflow.providers.standard.operators as m, pkgutil; print([x.name for x in pkgutil.iter_modules(m.__path__)])"` e usar o caminho correto.
- [ ] **Step 2:** Escrever a DAG: `@dag(dag_id="rag_document_enrichment", schedule=[Asset(name=INDEXED_DOCUMENTS_ASSET)], is_paused_upon_creation=False, catchup=False, max_active_runs=1, start_date=datetime(2026, 1, 1, tzinfo=UTC), tags=["rag", "agents", "hitl", "vtx"], default_args` com `retries=2` e backoff exponencial como a ingestão`)`. Fiação:
  - `collect_documents()`: `flatten_asset_extras([e.extra for e in ctx["triggering_asset_events"][asset]])`.
  - `load_text.expand(doc=docs)`: acrescenta `text` via `fetch_document_text(..., cfg.enrichment_max_chars)`.
  - `present = keep_with_text(loaded)`: descarta itens com `text == ""` (documento substituído ou apagado) com `logger.warning`; sem isso, confiança 0.0 mandaria documento inexistente para o HITL.
  - `summarize`, `classify`, `review`: cada um `@task(max_active_tis_per_dag=4)` mapeado sobre `present`, instanciando `EnrichmentAgents(cfg.openai_api_key, cfg.enrichment_model, cfg.enrichment_max_chars, mock=doc["mock"])` e retornando `model_dump()`.
  - `merge.expand(parts=present.zip(summaries, topics, reviews))`: chama `merge_enrichment`, com `model_label` `"mock-deterministic"` ou `cfg.enrichment_model`.
  - `split = partition(merged)` com `@task(multiple_outputs=True)`.
  - `publish.expand(item=split["auto"])`: `save_enrichment`; `False` vira `logger.warning`, sem exceção.
  - `requests = build_requests.expand(item=split["review"])` com `build_review_request`; `human_review = HITLOperator.partial(task_id="human_review", options=["Publicar", "Descartar"], defaults=["Descartar"], response_timeout=timedelta(hours=24)).expand_kwargs(requests)`.
  - `publish_reviewed.expand(pair=split["review"].zip(human_review.output))`: grava só se `is_publish_decision(decision)`; senão `logger.info("enriquecimento descartado ...")`.
- [ ] **Step 3:** Run: `make lint && make dags-sync`
  Expected: zero import errors; `rag_document_enrichment` listada e não pausada.
- [ ] **Step 4:** Run: `make dag-ingest TENANT=all MOCK=true` com documentos novos (`make reset && make up && make seed` antes, se tudo já estiver indexado) e esperar a run da enriquecimento.
  Expected: run `success`; `human_review` e `publish_reviewed` `skipped` (sem PII nas amostras); `make db-shell` com `SELECT filename, metadata->'enrichment'->'topics' FROM documents;` mostra tópicos nos 2 documentos.
- [ ] **Step 5:** Verificação manual do HITL: enviar ao MinIO `tenant_alpha/contato.md` com o texto `Contato do responsavel: ana@exemplo.com`, rodar `make dag-ingest TENANT=tenant_alpha MOCK=true`, aprovar "Publicar" na UI do Airflow (Required Actions). Expected: `publish_reviewed` grava; `metadata->'enrichment'->'review'->>'contains_pii'` = `true` para `contato.md`.
- [ ] **Step 6:** Commit: `feat(airflow): add multi-agent enrichment DAG with human review`.

### Task 5: E2E e documentação

**Files:**
- Modify: `scripts/test_e2e_stack.py`
- Modify: `CLAUDE.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: Task 4.

- [ ] **Step 1:** No E2E, depois do check de ingestão, adicionar `log_step("8/8 Validating multi-agent enrichment")`: verificar `GET /api/v2/dags/rag_document_enrichment` com `is_paused == False`; depois consultar a cada 3 s, por até 120 s, `SELECT COUNT(*) FROM documents WHERE metadata ? 'enrichment'` até ser >= número de documentos indexados na primeira ingestão. Renumerar os passos existentes para `/8` e a mensagem final para `ALL 8 E2E CHECKS PASSED!`.
- [ ] **Step 2:** Run: `make reset && make build up && make dags-sync && make seed && make test-e2e`
  Expected: `ALL 8 E2E CHECKS PASSED!`.
- [ ] **Step 3:** `CLAUDE.md`: fluxo 5 "Enriquecimento" (Asset → agentes em paralelo → merge → publicação automática ou HITL), regras "agentes vivem em `rag_pipeline/enrichment.py` sem importar `airflow`", "nada sinalizado é gravado sem aprovação humana; default `Descartar`", "payload do Asset é contrato: mudar exige mudar `build_indexed_event` e `flatten_asset_extras` juntos", e "E2E: 8 checagens". `README.md`: seção curta do fluxo com o passo manual do HITL da Task 4.
- [ ] **Step 4:** Run: `make ci`
  Expected: PASS.
- [ ] **Step 5:** Commit: `test(e2e): verify enrichment DAG end to end` e `docs(claude): document multi-agent enrichment flow`.
