import json
from collections.abc import Callable
from contextlib import contextmanager

from rag_pipeline.chunking import TextChunk


def _to_pgvector_literal(vec: list[float]) -> str:
    return "[" + ",".join(f"{v:.8f}" for v in vec) + "]"


def _default_connect(db_url: str):
    # Import tardio: o CI roda airflow/tests sem psycopg2 instalado.
    import psycopg2

    return psycopg2.connect(db_url)


class VectorRepository:
    def __init__(self, db_url: str, connect_fn: Callable = _default_connect) -> None:
        self._db_url = db_url
        self._connect = connect_fn

    @contextmanager
    def _transaction(self, tenant_id: str):
        conn = self._connect(self._db_url)
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT set_config('app.current_tenant', %s, true)", (tenant_id,))
                yield cur
        finally:
            conn.close()

    def hash_exists(self, tenant_id: str, content_hash: str) -> bool:
        with self._transaction(tenant_id) as cur:
            cur.execute(
                "SELECT 1 FROM documents WHERE tenant_id = %s AND content_hash = %s LIMIT 1",
                (tenant_id, content_hash),
            )
            return cur.fetchone() is not None

    def fetch_document_text(self, tenant_id: str, doc_id: str, max_chars: int) -> str:
        with self._transaction(tenant_id) as cur:
            cur.execute(
                """
                SELECT string_agg(content, E'\\n' ORDER BY chunk_index)
                FROM document_chunks
                WHERE tenant_id = %s AND document_id = %s
                """,
                (tenant_id, doc_id),
            )
            (text,) = cur.fetchone()
            return (text or "")[:max_chars]

    def save_curation(self, tenant_id: str, doc_id: str, curation: dict) -> bool:
        with self._transaction(tenant_id) as cur:
            cur.execute(
                """
                UPDATE documents
                SET metadata = metadata || jsonb_build_object('curation', %s::jsonb)
                WHERE tenant_id = %s AND id = %s
                """,
                (json.dumps(curation), tenant_id, doc_id),
            )
            return cur.rowcount == 1

    def record_ingestion_event(
        self,
        run_id: str,
        tenant_id: str,
        source_uri: str,
        content_hash: str,
        status: str,
        document_id: str | None,
        chunk_count: int,
    ) -> None:
        with self._transaction(tenant_id) as cur:
            cur.execute(
                """
                INSERT INTO ingestion_events (
                    run_id, tenant_id, source_uri, content_hash, document_id, status, chunk_count
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, tenant_id, source_uri) DO UPDATE SET
                    content_hash = EXCLUDED.content_hash,
                    document_id = EXCLUDED.document_id,
                    status = EXCLUDED.status,
                    chunk_count = EXCLUDED.chunk_count
                """,
                (run_id, tenant_id, source_uri, content_hash, document_id, status, chunk_count),
            )

    def record_curation_decision(self, decision: dict) -> None:
        with self._transaction(decision["tenant_id"]) as cur:
            cur.execute(
                """
                INSERT INTO curation_decisions (
                    run_id, tenant_id, document_id, route, decision, decision_source, contains_pii,
                    confidence, agent_error, review_requested_at, decided_at, model
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, document_id) DO UPDATE SET
                    tenant_id = EXCLUDED.tenant_id,
                    route = EXCLUDED.route,
                    decision = EXCLUDED.decision,
                    decision_source = EXCLUDED.decision_source,
                    contains_pii = EXCLUDED.contains_pii,
                    confidence = EXCLUDED.confidence,
                    agent_error = EXCLUDED.agent_error,
                    review_requested_at = EXCLUDED.review_requested_at,
                    decided_at = EXCLUDED.decided_at,
                    model = EXCLUDED.model
                """,
                (
                    decision["run_id"],
                    decision["tenant_id"],
                    decision["document_id"],
                    decision["route"],
                    decision["decision"],
                    decision["decision_source"],
                    decision["contains_pii"],
                    decision["confidence"],
                    decision["agent_error"],
                    decision["review_requested_at"],
                    decision["decided_at"],
                    decision["model"],
                ),
            )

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
        from psycopg2.extras import execute_values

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
