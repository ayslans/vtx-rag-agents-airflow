import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.sdk import Asset, Param, dag, get_current_context, task

from rag_pipeline.chunking import chunk_document, compute_sha256
from rag_pipeline.config import INDEXED_DOCUMENTS_ASSET, PipelineConfig
from rag_pipeline.embeddings import BatchEmbedder
from rag_pipeline.enrichment import build_indexed_event
from rag_pipeline.repository import VectorRepository
from rag_pipeline.storage import MinIOStorage

logger = logging.getLogger(__name__)

INDEXED_DOCUMENTS = Asset(name=INDEXED_DOCUMENTS_ASSET)


@dag(
    dag_id="rag_minio_pgvector_ingestion",
    description="Ingest documents from MinIO, deduplicate via SHA-256, embed in batches, and upsert into pgvector.",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["rag", "pgvector", "minio", "vtx"],
    params={
        "tenant_id": Param("all", type="string", description="Tenant prefix in MinIO or 'all'."),
        "mock_embeddings": Param(False, type="boolean", description="Use deterministic local embeddings."),
    },
    default_args={
        "owner": "vtx-ai",
        "retries": 3,
        "retry_delay": timedelta(seconds=15),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=5),
    },
)
def rag_minio_pgvector_ingestion():
    @task
    def discover_documents() -> list[dict[str, Any]]:
        ctx = get_current_context()
        tenant_id = ctx["params"]["tenant_id"]
        cfg = PipelineConfig.from_env()
        storage = MinIOStorage(
            cfg.minio_endpoint, cfg.minio_access_key, cfg.minio_secret_key, cfg.minio_bucket
        )
        docs = storage.list_documents(tenant_filter=tenant_id)
        logger.info("Discovered %d supported document(s) for tenant='%s'", len(docs), tenant_id)
        return docs

    @task(max_active_tis_per_dag=4)
    def ingest_document(doc: dict[str, Any]) -> dict[str, Any]:
        ctx = get_current_context()
        mock_flag = bool(ctx["params"]["mock_embeddings"])
        cfg = PipelineConfig.from_env()

        storage = MinIOStorage(
            cfg.minio_endpoint, cfg.minio_access_key, cfg.minio_secret_key, cfg.minio_bucket
        )
        repo = VectorRepository(cfg.rag_db_url)

        raw_bytes = storage.download_bytes(doc["key"])
        content_hash = compute_sha256(raw_bytes)

        if repo.hash_exists(doc["tenant_id"], content_hash):
            logger.info("Skipping duplicate: %s (sha256=%s)", doc["source_uri"], content_hash[:12])
            return {
                "tenant_id": doc["tenant_id"],
                "key": doc["key"],
                "status": "skipped",
                "chunks": 0,
            }

        chunks = chunk_document(raw_bytes, doc["filename"], cfg.chunk_size, cfg.chunk_overlap)
        if not chunks:
            logger.warning("No extractable text found in %s", doc["source_uri"])
            return {
                "tenant_id": doc["tenant_id"],
                "key": doc["key"],
                "status": "empty",
                "chunks": 0,
            }

        embedder = BatchEmbedder(
            api_key=cfg.openai_api_key,
            model=cfg.embedding_model,
            dimensions=cfg.embedding_dims,
            batch_size=cfg.embedding_batch_size,
            mock=mock_flag,
        )
        embeddings = embedder.embed_texts([c.content for c in chunks])

        doc_id = repo.upsert_document(
            tenant_id=doc["tenant_id"],
            source_uri=doc["source_uri"],
            filename=doc["filename"],
            content_hash=content_hash,
            chunks=chunks,
            embeddings=embeddings,
            doc_metadata={
                "bucket": doc["bucket"],
                "key": doc["key"],
                "embedding_model": "mock-deterministic" if embedder.is_mock else cfg.embedding_model,
            },
        )
        logger.info(
            "Indexed %s -> doc_id=%s (%d chunks, mock=%s)",
            doc["source_uri"], doc_id, len(chunks), embedder.is_mock,
        )
        return {
            "tenant_id": doc["tenant_id"],
            "key": doc["key"],
            "status": "indexed",
            "doc_id": doc_id,
            "chunks": len(chunks),
        }

    # Indices que falharam chegam ausentes; sem nenhum sucesso a task vira upstream_failed e nao emite o asset.
    @task(outlets=[INDEXED_DOCUMENTS], trigger_rule="all_done_min_one_success")
    def summarize_run(results: list[dict[str, Any]]) -> dict[str, int]:
        ctx = get_current_context()
        ctx["outlet_events"][INDEXED_DOCUMENTS].extra = build_indexed_event(
            results, bool(ctx["params"]["mock_embeddings"])
        )
        summary = {
            "total_files": len(results),
            "indexed": sum(1 for r in results if r["status"] == "indexed"),
            "skipped": sum(1 for r in results if r["status"] == "skipped"),
            "empty": sum(1 for r in results if r["status"] == "empty"),
            "total_chunks": sum(r["chunks"] for r in results),
        }
        logger.info("Ingestion summary: %s", summary)
        return summary

    documents = discover_documents()
    results = ingest_document.expand(doc=documents)
    summarize_run(results)


rag_minio_pgvector_ingestion()
