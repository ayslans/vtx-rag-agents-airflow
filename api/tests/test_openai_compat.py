import json

import httpx
import pytest
from test_agent_and_http import _build_service

from domain.entities import AgentStreamEvent
from infrastructure.config import Settings
from infrastructure.knowledge_tenants import list_tenants
from interfaces.http.app import app
from interfaces.http.deps import get_agent_service, get_settings


@pytest.fixture
async def compat_client(tmp_path):
    for name in ("financeiro", ".oculta", "nome invalido"):
        (tmp_path / name).mkdir()
    service, repo, _ = _build_service()
    settings = Settings(knowledge_dir=str(tmp_path), default_tenant="local", openai_compat_api_key="k-test")
    app.dependency_overrides[get_settings] = lambda: settings
    app.dependency_overrides[get_agent_service] = lambda: service
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        client.service, client.repo = service, repo
        yield client
    app.dependency_overrides.clear()


def test_list_tenants_includes_default_and_valid_subfolders(tmp_path):
    for name in ("financeiro", ".oculta", "nome invalido"):
        (tmp_path / name).mkdir()
    assert list_tenants(str(tmp_path), "local") == ["financeiro", "local"]


def test_list_tenants_missing_dir_returns_default_only(tmp_path):
    assert list_tenants(str(tmp_path / "ausente"), "local") == ["local"]


async def test_models_requires_bearer_key(compat_client):
    assert (await compat_client.get("/v1/models")).status_code == 401
    bad = await compat_client.get("/v1/models", headers={"Authorization": "Bearer errada"})
    assert bad.status_code == 401


async def test_empty_configured_key_rejects_everything(compat_client):
    app.dependency_overrides[get_settings] = lambda: Settings(openai_compat_api_key="")
    resp = await compat_client.get("/v1/models", headers={"Authorization": "Bearer "})
    assert resp.status_code == 401


async def test_models_lists_one_model_per_tenant(compat_client):
    resp = await compat_client.get("/v1/models", headers={"Authorization": "Bearer k-test"})
    body = resp.json()
    assert body["object"] == "list"
    assert [m["id"] for m in body["data"]] == ["vtx-rag:financeiro", "vtx-rag:local"]
    assert all(m["object"] == "model" and m["owned_by"] == "vtx" for m in body["data"])


AUTH = {"Authorization": "Bearer k-test"}
URL = "/v1/chat/completions"


def _payload(content="Explique o pipeline", model="vtx-rag:local", **extra):
    return {"model": model, "messages": [{"role": "user", "content": content}], **extra}


async def test_chat_completion_sync_returns_openai_shape(compat_client):
    resp = await compat_client.post(URL, headers=AUTH, json=_payload())
    body = resp.json()
    assert resp.status_code == 200 and body["object"] == "chat.completion"
    assert body["model"] == "vtx-rag:local"
    assert body["choices"][0]["message"]["role"] == "assistant"
    assert "arquitetura_rag.pdf" in body["choices"][0]["message"]["content"]
    assert body["choices"][0]["finish_reason"] == "stop"


async def test_chat_completion_stream_emits_chunks_and_done(compat_client):
    resp = await compat_client.post(URL, headers=AUTH, json=_payload(stream=True))
    assert resp.headers["content-type"].startswith("text/event-stream")
    lines = [line for line in resp.text.splitlines() if line.startswith("data: ")]
    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(line[6:]) for line in lines[:-1]]
    assert all(c["object"] == "chat.completion.chunk" for c in chunks)
    assert chunks[0]["choices"][0]["delta"]["role"] == "assistant"
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"
    assert "arquitetura_rag.pdf" in "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)


@pytest.mark.parametrize("model", ["gpt-4", "vtx-rag:../x", "vtx-rag:inexistente"])
async def test_unknown_model_returns_404_without_calling_agent(compat_client, model):
    resp = await compat_client.post(URL, headers=AUTH, json=_payload(model=model))
    assert resp.status_code == 404
    assert compat_client.repo.last_tenant is None


async def test_chat_completions_requires_api_key(compat_client):
    assert (await compat_client.post(URL, json=_payload())).status_code == 401


async def test_tenant_comes_from_model_and_reaches_search(compat_client):
    resp = await compat_client.post(URL, headers=AUTH, json=_payload(model="vtx-rag:financeiro"))
    assert resp.status_code == 200
    assert compat_client.repo.last_tenant == "financeiro"


async def test_uses_last_user_message_and_text_parts(compat_client):
    messages = [
        {"role": "system", "content": "regras"},
        {"role": "user", "content": "antiga"},
        {"role": "assistant", "content": "resposta"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Explique o pipeline"},
                {"type": "image_url", "image_url": {"url": "http://x/y.png"}},
            ],
        },
    ]
    resp = await compat_client.post(URL, headers=AUTH, json={"model": "vtx-rag:local", "messages": messages})
    assert resp.status_code == 200
    assert "arquitetura_rag.pdf" in resp.json()["choices"][0]["message"]["content"]


async def test_no_user_message_or_too_long_returns_400(compat_client):
    only_system = {"model": "vtx-rag:local", "messages": [{"role": "system", "content": "regras"}]}
    assert (await compat_client.post(URL, headers=AUTH, json=only_system)).status_code == 400
    assert (await compat_client.post(URL, headers=AUTH, json=_payload("x" * 2001))).status_code == 400


async def test_chat_id_header_scopes_thread_memory(compat_client):
    headers = {**AUTH, "X-OpenWebUI-Chat-Id": "chat-1"}
    for _ in range(2):
        assert (await compat_client.post(URL, headers=headers, json=_payload())).status_code == 200
    history = await compat_client.service.get_thread_history("local", "chat-1")
    assert len(history) == 4


async def test_stream_error_ends_with_error_chunk_and_done(compat_client):
    class _BrokenService:
        async def stream_chat(self, tenant_id, message, top_k=5, thread_id=None):
            yield AgentStreamEvent("token", {"content": "parcial "})
            raise RuntimeError("ollama fora")

    app.dependency_overrides[get_agent_service] = lambda: _BrokenService()
    resp = await compat_client.post(URL, headers=AUTH, json=_payload(stream=True))
    lines = [line for line in resp.text.splitlines() if line.startswith("data: ")]
    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(line[6:]) for line in lines[:-1]]
    contents = [c["choices"][0]["delta"].get("content", "") for c in chunks]
    assert "ollama fora" in "".join(contents)
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"


async def test_sync_error_returns_502(compat_client):
    class _BrokenService:
        async def stream_chat(self, tenant_id, message, top_k=5, thread_id=None):
            raise RuntimeError("ollama fora")
            yield

    app.dependency_overrides[get_agent_service] = lambda: _BrokenService()
    resp = await compat_client.post(URL, headers=AUTH, json=_payload())
    assert resp.status_code == 502
