import ast
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pymupdf
import pytest

from rag_pipeline.chunking import chunk_document, compute_sha256
from rag_pipeline.embeddings import BatchEmbedder
from rag_pipeline.maintenance import CheckpointPruner, PruningStats
from rag_pipeline.repository import VectorRepository


class _FakeCursor:
    def __init__(self, fetchone_value: tuple[Any, ...] | None = None, rowcount: int = 0) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self._fetchone_value = fetchone_value
        self.rowcount = rowcount

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.executed.append((sql, params))

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._fetchone_value


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def __enter__(self) -> "_FakeConnection":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


def _repo(cursor: _FakeCursor) -> VectorRepository:
    conn = _FakeConnection(cursor)
    return VectorRepository("postgresql://x", connect_fn=lambda _: conn)


def test_fetch_document_text_sets_tenant_then_filters_by_tenant() -> None:
    cursor = _FakeCursor(fetchone_value=("abcdef",))

    assert _repo(cursor).fetch_document_text("tenant_a", "doc-1", max_chars=3) == "abc"

    (sql0, p0), (sql1, p1) = cursor.executed
    assert "set_config('app.current_tenant'" in sql0 and p0 == ("tenant_a",)
    assert "tenant_id = %s" in sql1 and "document_id = %s" in sql1 and p1[:2] == ("tenant_a", "doc-1")


def test_fetch_document_text_returns_empty_when_document_missing() -> None:
    cursor = _FakeCursor(fetchone_value=(None,))

    assert _repo(cursor).fetch_document_text("tenant_a", "gone", max_chars=100) == ""


def test_save_curation_merges_jsonb_scoped_by_tenant() -> None:
    cursor = _FakeCursor(rowcount=1)

    assert _repo(cursor).save_curation("tenant_a", "doc-1", {"summary": "s"}) is True

    sql, params = cursor.executed[-1]
    assert "metadata || jsonb_build_object('curation'" in sql and "tenant_id = %s" in sql
    assert json.loads(params[0]) == {"summary": "s"} and params[1:] == ("tenant_a", "doc-1")


def test_save_curation_returns_false_when_no_row_matches() -> None:
    cursor = _FakeCursor(rowcount=0)

    assert _repo(cursor).save_curation("tenant_b", "doc-of-tenant-a", {}) is False


def test_record_ingestion_event_sets_tenant_then_upserts() -> None:
    cursor = _FakeCursor()

    _repo(cursor).record_ingestion_event("run-1", "tenant_a", "s3://f.pdf", "h" * 64, "indexed", "doc-1", 3)

    (sql0, p0), (sql1, p1) = cursor.executed
    assert "set_config('app.current_tenant'" in sql0 and p0 == ("tenant_a",)
    assert "INSERT INTO ingestion_events" in sql1 and "ON CONFLICT (run_id, tenant_id, source_uri)" in sql1
    assert p1 == ("run-1", "tenant_a", "s3://f.pdf", "h" * 64, "doc-1", "indexed", 3)


def test_record_curation_decision_is_idempotent_upsert() -> None:
    cursor = _FakeCursor()
    decision = {
        "run_id": "run-1",
        "tenant_id": "tenant_a",
        "document_id": "doc-1",
        "route": "human_review",
        "decision": "discarded",
        "decision_source": "timeout",
        "contains_pii": True,
        "confidence": 0.4,
        "agent_error": False,
        "review_requested_at": None,
        "decided_at": "2026-12-13T00:00:00+00:00",
        "model": "gpt-4o-mini",
    }

    _repo(cursor).record_curation_decision(decision)

    (sql0, p0), (sql1, p1) = cursor.executed
    assert "set_config('app.current_tenant'" in sql0 and p0 == ("tenant_a",)
    assert "INSERT INTO curation_decisions" in sql1 and "ON CONFLICT (run_id, document_id) DO UPDATE" in sql1
    assert p1 == tuple(decision.values())


def test_record_pruning_run_inserts_stats() -> None:
    cursor = _FakeCursor()
    conn = _FakeConnection(cursor)
    stats = PruningStats(False, 1, 2, 3, 4).to_dict()

    CheckpointPruner("postgresql://x", connect_fn=lambda _: conn).record_run("run-1", stats, True)

    ((sql, params),) = cursor.executed
    assert "INSERT INTO memory_pruning_runs" in sql and "ON CONFLICT (run_id) DO NOTHING" in sql
    assert params == ("run-1", False, 1, 2, 3, 4, 10, True) and conn.closed


def _make_pdf(pages: list[str]) -> bytes:
    doc = pymupdf.open()
    for text in pages:
        page = doc.new_page()
        page.insert_text((50, 72), text)
    return doc.tobytes()


def test_compute_sha256_is_deterministic() -> None:
    payload = b"vtx-rag-airflow-dedup"
    digest_a = compute_sha256(payload)
    digest_b = compute_sha256(payload)

    assert digest_a == digest_b
    assert len(digest_a) == 64
    assert digest_a != compute_sha256(b"other-content")


def test_chunk_document_markdown_applies_overlap_and_metadata() -> None:
    text = ("A" * 60 + " " + "B" * 60 + " " + "C" * 60).encode("utf-8")
    chunks = chunk_document(text, filename="guia.md", chunk_size=80, overlap=20)

    assert len(chunks) >= 3
    assert [c.index for c in chunks] == list(range(len(chunks)))
    assert all(c.metadata["filename"] == "guia.md" and c.metadata["page"] == 1 for c in chunks)
    assert chunks[1].metadata["char_start"] == 60


def test_chunk_document_pdf_preserves_page_numbers() -> None:
    pdf_bytes = _make_pdf(["Conteudo da pagina um.", "Conteudo da pagina dois."])
    chunks = chunk_document(pdf_bytes, filename="manual.pdf", chunk_size=500, overlap=50)

    assert len(chunks) == 2
    assert chunks[0].metadata["page"] == 1
    assert "pagina um" in chunks[0].content
    assert chunks[1].metadata["page"] == 2
    assert "pagina dois" in chunks[1].content


class _FakeEmbeddingsClient:
    def __init__(self) -> None:
        self.batches: list[list[str]] = []
        self.embeddings = self

    def create(self, model: str, input: list[str], dimensions: int) -> SimpleNamespace:
        self.batches.append(input)
        # devolve fora de ordem para provar que o embedder reordena por index
        data = [SimpleNamespace(index=i, embedding=[float(len(t)), float(i)]) for i, t in enumerate(input)]
        return SimpleNamespace(data=list(reversed(data)))


def test_batch_embedder_splits_batches_and_keeps_order() -> None:
    client = _FakeEmbeddingsClient()
    embedder = BatchEmbedder(api_key="", model="m", dimensions=2, batch_size=2, client=client)
    vecs = embedder.embed_texts(["a", "bb", "ccc"])

    assert client.batches == [["a", "bb"], ["ccc"]]
    assert vecs == [[1.0, 0.0], [2.0, 1.0], [3.0, 0.0]]
    assert embedder.embed_texts([]) == []


@pytest.mark.parametrize("key", ["", "sk-proj-replace-me"])
def test_batch_embedder_refuses_missing_or_placeholder_key(key: str) -> None:
    with pytest.raises(ValueError, match="OPENAI_API_KEY"):
        BatchEmbedder(api_key=key, model="m", dimensions=2)


DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


def _trigger_rule(dag_file: str, task_name: str) -> str | None:
    tree = ast.parse((DAGS_DIR / dag_file).read_text(encoding="utf-8"))
    fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == task_name)
    for deco in fn.decorator_list:
        for kw in getattr(deco, "keywords", []):
            if kw.arg == "trigger_rule":
                return kw.value.value
    return None


# Verificado no Airflow 3.4.1: o reduce recebe so os indices que deram certo e vira upstream_failed se nenhum deu.
@pytest.mark.parametrize(
    ("dag_file", "task_name"),
    [
        ("rag_document_ingestion_dag.py", "summarize_run"),
        ("rag_document_curation_dag.py", "keep_with_text"),
        ("rag_document_curation_dag.py", "auto_items"),
        ("rag_document_curation_dag.py", "review_items"),
    ],
)
def test_reduce_tasks_tolerate_partial_mapped_failure(dag_file: str, task_name: str) -> None:
    assert _trigger_rule(dag_file, task_name) == "all_done_min_one_success"


def _outlet_names(dag_file: str, task_name: str) -> list[str]:
    tree = ast.parse((DAGS_DIR / dag_file).read_text(encoding="utf-8"))
    fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == task_name)
    return [
        el.id
        for deco in fn.decorator_list
        for kw in getattr(deco, "keywords", [])
        if kw.arg == "outlets"
        for el in kw.value.elts
    ]


@pytest.mark.parametrize("task_name", ["publish", "publish_reviewed"])
def test_publish_tasks_emit_curated_documents_asset(task_name: str) -> None:
    assert "CURATED_DOCUMENTS" in _outlet_names("rag_document_curation_dag.py", task_name)


def test_tenant_metrics_dag_runs_dbt_locally_from_isolated_venv() -> None:
    tree = ast.parse((DAGS_DIR / "rag_tenant_metrics_dag.py").read_text(encoding="utf-8"))
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    attrs = {ast.unparse(n) for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    kwargs = {kw.arg: kw.value for n in ast.walk(tree) if isinstance(n, ast.Call) for kw in n.keywords}

    assert "ExecutionMode.LOCAL" in attrs
    assert kwargs["dbt_executable_path"].value == "/opt/dbt-venv/bin/dbt"
    assert kwargs["max_active_runs"].value == 1
    assert kwargs["catchup"].value is False
    assert kwargs["is_paused_upon_creation"].value is False
    assert {"INDEXED_DOCUMENTS_ASSET", "CURATED_DOCUMENTS_ASSET"} <= names
    # Falha das metricas nao pode afetar ingestao/curadoria: nenhuma dependencia reversa.
    for dag_file in ("rag_document_ingestion_dag.py", "rag_document_curation_dag.py"):
        assert "rag_tenant_metrics" not in (DAGS_DIR / dag_file).read_text(encoding="utf-8")
