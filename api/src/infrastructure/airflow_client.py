from typing import Any

import httpx


class AirflowRestClient:
    def __init__(
        self,
        http_client: httpx.AsyncClient,
        api_url: str,
        username: str,
        password: str,
        dag_id: str,
    ) -> None:
        self._http = http_client
        self._api_url = api_url.rstrip("/")
        self._auth = (username, password)
        self._dag_id = dag_id

    async def trigger_ingestion(
        self,
        tenant_id: str,
        mock_embeddings: bool = False,
        dag_id: str | None = None,
    ) -> dict[str, Any]:
        target_dag = dag_id or self._dag_id
        url = f"{self._api_url}/dags/{target_dag}/dagRuns"
        payload = {"conf": {"tenant_id": tenant_id, "mock_embeddings": mock_embeddings}}
        resp = await self._http.post(url, json=payload, auth=self._auth, timeout=15.0)
        resp.raise_for_status()
        data = resp.json()
        return {
            "dag_id": data.get("dag_id", target_dag),
            "dag_run_id": data.get("dag_run_id"),
            "state": data.get("state"),
        }
