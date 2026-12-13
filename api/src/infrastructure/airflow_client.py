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
        self._credentials = {"username": username, "password": password}
        self._dag_id = dag_id

    async def _get_token(self) -> str:
        resp = await self._http.post(f"{self._api_url}/auth/token", json=self._credentials, timeout=15.0)
        resp.raise_for_status()
        try:
            return resp.json()["access_token"]
        except (ValueError, KeyError, TypeError) as exc:
            # Mantem o contrato httpx.HTTPError -> 502 na rota.
            raise httpx.HTTPError("resposta de token do Airflow sem access_token") from exc

    async def trigger_ingestion(self, tenant_id: str, mock_embeddings: bool = False) -> dict[str, Any]:
        token = await self._get_token()
        url = f"{self._api_url}/api/v2/dags/{self._dag_id}/dagRuns"
        payload = {"logical_date": None, "conf": {"tenant_id": tenant_id, "mock_embeddings": mock_embeddings}}
        resp = await self._http.post(
            url, json=payload, headers={"Authorization": f"Bearer {token}"}, timeout=15.0
        )
        resp.raise_for_status()
        data = resp.json()
        return {
            "dag_id": data.get("dag_id", self._dag_id),
            "dag_run_id": data.get("dag_run_id"),
            "state": data.get("state"),
        }
