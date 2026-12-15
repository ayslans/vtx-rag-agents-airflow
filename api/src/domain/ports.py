from typing import Any, Protocol

from domain.entities import RetrievedChunk


class EmbeddingPort(Protocol):
    @property
    def is_mock(self) -> bool: ...
    async def embed_query(self, text: str) -> list[float]: ...


class VectorSearchPort(Protocol):
    async def hybrid_search(
        self,
        tenant_id: str,
        query_text: str,
        query_embedding: list[float],
        match_count: int = 5,
    ) -> list[RetrievedChunk]: ...


class AirflowTriggerPort(Protocol):
    async def trigger_ingestion(
        self,
        tenant_id: str,
        mock_embeddings: bool = False,
        dag_id: str | None = None,
    ) -> dict[str, Any]: ...
