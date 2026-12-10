from typing import Any

import httpx
import pytest

from application.agent_service import RagAgentService
from domain.entities import RetrievedChunk
from interfaces.http.app import app, get_agent_service


class _FakeEmbedder:
    @property
    def is_mock(self) -> bool:
        return True

    async def embed_query(self, text: str) -> list[float]:
        return [0.1, 0.2, 0.3]


class _FakeSearchRepo:
    def __init__(self, hits: list[RetrievedChunk]) -> None:
        self._hits = hits
        self.last_tenant: str | None = None

    async def hybrid_search(
        self,
        tenant_id: str,
        query_text: str,
        query_embedding: list[float],
        match_count: int = 5,
    ) -> list[RetrievedChunk]:
        self.last_tenant = tenant_id
        return self._hits[:match_count]


class _FakeAirflow:
    def __init__(self) -> None:
        self.triggered_tenants: list[str] = []

    async def trigger_ingestion(self, tenant_id: str, mock_embeddings: bool = False) -> dict[str, Any]:
        self.triggered_tenants.append(tenant_id)
        return {
            "dag_id": "rag_minio_pgvector_ingestion",
            "dag_run_id": f"manual__{tenant_id}",
            "state": "queued",
        }


def _build_service() -> tuple[RagAgentService, _FakeSearchRepo, _FakeAirflow]:
    hits = [
        RetrievedChunk(
            chunk_id="chunk-1",
            document_id="doc-1",
            content="O pipeline usa Airflow com deduplicacao SHA-256 e indice HNSW.",
            metadata={"filename": "arquitetura_rag.pdf", "page": 1},
            rrf_score=0.0325,
        )
    ]
    repo = _FakeSearchRepo(hits)
    airflow = _FakeAirflow()
    service = RagAgentService(
        embedder=_FakeEmbedder(),
        search_repo=repo,
        airflow_client=airflow,
        openai_api_key="",
        llm_model="gpt-4o-mini",
        use_mock=True,
    )
    return service, repo, airflow


async def test_agent_stream_chat_emits_sources_tokens_and_done() -> None:
    service, repo, _ = _build_service()
    events = [evt async for evt in service.stream_chat("tenant_alpha", "Como funciona o HNSW?", top_k=3)]

    event_names = [e.event for e in events]
    assert repo.last_tenant == "tenant_alpha"
    assert event_names[0] == "status"
    assert "sources" in event_names
    assert "token" in event_names
    assert event_names[-1] == "done"


async def test_agent_stream_chat_triggers_airflow_dag_as_a_tool() -> None:
    service, _, airflow = _build_service()
    events = [evt async for evt in service.stream_chat("tenant_beta", "Favor reindexar documentos no Airflow")]

    assert airflow.triggered_tenants == ["tenant_beta"]
    tool_events = [e for e in events if e.event == "tool_result"]
    assert len(tool_events) == 1
    assert tool_events[0].data["tool"] == "trigger_reingestion"
    assert tool_events[0].data["result"]["state"] == "queued"


@pytest.fixture
def override_agent_service() -> RagAgentService:
    service, _, _ = _build_service()
    app.dependency_overrides[get_agent_service] = lambda: service
    try:
        yield service
    finally:
        app.dependency_overrides.clear()


async def test_http_search_requires_tenant_header(override_agent_service: RagAgentService) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post("/v1/search", json={"query": "HNSW", "top_k": 3})

    assert resp.status_code == 400
    assert "X-Tenant-ID" in resp.json()["detail"]


async def test_http_search_and_sse_chat_endpoints(override_agent_service: RagAgentService) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        search_resp = await client.post(
            "/v1/search",
            headers={"X-Tenant-ID": "tenant_alpha"},
            json={"query": "Airflow SHA-256", "top_k": 3},
        )
        assert search_resp.status_code == 200
        body = search_resp.json()
        assert body["tenant_id"] == "tenant_alpha"
        assert body["total"] == 1
        assert body["hits"][0]["metadata"]["filename"] == "arquitetura_rag.pdf"

        chat_resp = await client.post(
            "/v1/agent/chat",
            headers={"X-Tenant-ID": "tenant_alpha"},
            json={"message": "Explique o pipeline RAG"},
        )
        assert chat_resp.status_code == 200
        assert chat_resp.headers["content-type"].startswith("text/event-stream")
        assert "event: sources" in chat_resp.text
        assert "event: token" in chat_resp.text
        assert "event: done" in chat_resp.text
