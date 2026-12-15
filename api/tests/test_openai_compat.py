import httpx
import pytest
from test_agent_and_http import _build_service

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
