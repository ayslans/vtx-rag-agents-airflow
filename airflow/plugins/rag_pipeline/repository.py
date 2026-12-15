import json
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import execute_values

from rag_pipeline.chunking import TextChunk


def _to_pgvector_literal(vec: list[float]) -> str:
    return "[" + ",".join(f"{v:.8f}" for v in vec) + "]"


class VectorRepository:
    def __init__(self, db_url: str) -> None:
        self._db_url = db_url

    @contextmanager
    def _transaction(self, tenant_id: str):
        conn = psycopg2.connect(self._db_url)
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT set_config('app.current_tenant', %s, true)", (tenant_id,))
                yield cur
        finally:
            conn.close()

    def list_local_tenants(self, uri_prefix: str) -> list[str]:
        # Sem set_config de proposito: conexao superusuario precisa enxergar todos os tenants.
        conn = psycopg2.connect(self._db_url)
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT DISTINCT tenant_id FROM documents WHERE source_uri LIKE %s ORDER BY tenant_id",
                    (f"{uri_prefix}%",),
                )
                return [row[0] for row in cur.fetchall()]
        finally:
            conn.close()

    def hash_exists(
        self, tenant_id: str, content_hash: str, embedding_model: str | None = None
    ) -> bool:
        with self._transaction(tenant_id) as cur:
            if embedding_model:
                cur.execute(
                    """
                    SELECT 1 FROM documents
                    WHERE tenant_id = %s
                      AND content_hash = %s
                      AND metadata->>'embedding_model' = %s
                    LIMIT 1
                    """,
                    (tenant_id, content_hash, embedding_model),
                )
            else:
                cur.execute(
                    "SELECT 1 FROM documents WHERE tenant_id = %s AND content_hash = %s LIMIT 1",
                    (tenant_id, content_hash),
                )
            return cur.fetchone() is not None

    def delete_missing_sources(
        self, tenant_id: str, uri_prefix: str, active_uris: list[str]
    ) -> int:
        with self._transaction(tenant_id) as cur:
            if active_uris:
                cur.execute(
                    """
                    DELETE FROM documents
                    WHERE tenant_id = %s
                      AND source_uri LIKE %s
                      AND NOT (source_uri = ANY(%s))
                    """,
                    (tenant_id, f"{uri_prefix}%", active_uris),
                )
            else:
                cur.execute(
                    "DELETE FROM documents WHERE tenant_id = %s AND source_uri LIKE %s",
                    (tenant_id, f"{uri_prefix}%"),
                )
            return cur.rowcount

    def upsert_document(
        self,
        tenant_id: str,
        source_uri: str,
        filename: str,
        content_hash: str,
        chunks: list[TextChunk],
        embeddings: list[list[float]],
        doc_metadata: dict,
    ) -> str:
        with self._transaction(tenant_id) as cur:
            cur.execute(
                "DELETE FROM documents WHERE tenant_id = %s AND source_uri = %s",
                (tenant_id, source_uri),
            )
            cur.execute(
                """
                INSERT INTO documents (tenant_id, source_uri, filename, content_hash, status, metadata)
                VALUES (%s, %s, %s, %s, 'indexed', %s::jsonb)
                RETURNING id
                """,
                (tenant_id, source_uri, filename, content_hash, json.dumps(doc_metadata)),
            )
            doc_id = str(cur.fetchone()[0])

            rows = [
                (
                    doc_id,
                    tenant_id,
                    chunk.index,
                    chunk.content,
                    json.dumps(chunk.metadata),
                    _to_pgvector_literal(emb),
                )
                for chunk, emb in zip(chunks, embeddings, strict=True)
            ]

            execute_values(
                cur,
                """
                INSERT INTO document_chunks (
                    document_id, tenant_id, chunk_index, content, metadata, embedding
                ) VALUES %s
                """,
                rows,
                template="(%s, %s, %s, %s, %s::jsonb, %s::vector)",
                page_size=100,
            )
            return doc_id
