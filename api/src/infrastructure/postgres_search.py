import json

import asyncpg

from domain.entities import RetrievedChunk


def _to_pgvector(vec: list[float]) -> str:
    return "[" + ",".join(f"{v:.8f}" for v in vec) + "]"


class AsyncPgHybridSearchRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def hybrid_search(
        self,
        tenant_id: str,
        query_text: str,
        query_embedding: list[float],
        match_count: int = 5,
    ) -> list[RetrievedChunk]:
        vec_literal = _to_pgvector(query_embedding)
        async with self._pool.acquire() as conn, conn.transaction():
            await conn.execute("SELECT set_config('app.current_tenant', $1, true)", tenant_id)
            rows = await conn.fetch(
                """
                SELECT chunk_id, document_id, content, metadata, rrf_score
                FROM hybrid_search_chunks($1, $2::vector, $3)
                """,
                query_text,
                vec_literal,
                match_count,
            )

        return [
            RetrievedChunk(
                chunk_id=str(row["chunk_id"]),
                document_id=str(row["document_id"]),
                content=row["content"],
                metadata=json.loads(row["metadata"]) if isinstance(row["metadata"], str) else dict(row["metadata"]),
                rrf_score=float(row["rrf_score"]),
            )
            for row in rows
        ]
