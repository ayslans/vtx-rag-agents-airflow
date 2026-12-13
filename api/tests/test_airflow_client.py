import json

import httpx
import pytest

from infrastructure.airflow_client import AirflowRestClient


def _build(auth_status: int = 200) -> tuple[AirflowRestClient, list[httpx.Request]]:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if request.url.path == "/auth/token":
            return httpx.Response(auth_status, json={"access_token": "tok"})
        return httpx.Response(200, json={"dag_run_id": "r1", "state": "queued"})

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return AirflowRestClient(http, "http://airflow", "u", "p", "dag_x"), calls


async def test_trigger_ingestion_gets_token_then_posts_v2_dag_run() -> None:
    client, calls = _build()

    result = await client.trigger_ingestion("tenant_alpha", mock_embeddings=True)

    assert [r.url.path for r in calls] == ["/auth/token", "/api/v2/dags/dag_x/dagRuns"]
    assert json.loads(calls[0].content) == {"username": "u", "password": "p"}
    assert calls[1].headers["Authorization"] == "Bearer tok"
    assert json.loads(calls[1].content) == {
        "logical_date": None,
        "conf": {"tenant_id": "tenant_alpha", "mock_embeddings": True},
    }
    assert result == {"dag_id": "dag_x", "dag_run_id": "r1", "state": "queued"}


async def test_trigger_ingestion_requests_fresh_token_each_call() -> None:
    client, calls = _build()

    await client.trigger_ingestion("t1")
    await client.trigger_ingestion("t2")

    assert [r.url.path for r in calls].count("/auth/token") == 2


async def test_trigger_ingestion_raises_on_auth_failure() -> None:
    client, _ = _build(auth_status=401)

    with pytest.raises(httpx.HTTPStatusError):
        await client.trigger_ingestion("t1")


@pytest.mark.parametrize(
    "token_response",
    [httpx.Response(200, json={"detail": "sem token"}), httpx.Response(200, text="<html>oops</html>")],
)
async def test_trigger_ingestion_raises_http_error_on_malformed_token(token_response: httpx.Response) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return token_response

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = AirflowRestClient(http, "http://airflow", "u", "p", "dag_x")

    with pytest.raises(httpx.HTTPError):
        await client.trigger_ingestion("t1")
