import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from rag_pipeline.chunking import chunk_document, compute_sha256
from rag_pipeline.config import PipelineConfig
from rag_pipeline.embeddings import BatchEmbedder
from rag_pipeline.local_sync import (
    LOCAL_SUPPORTED_EXTENSIONS,
    check_knowledge_dir,
    discover_local_knowledge,
    plan_reconciliation,
)
from rag_pipeline.repository import VectorRepository

logger = logging.getLogger(__name__)


@dag(
    dag_id="rag_knowledge_folder_sync",
    description="Autonomously syncs ./conhecimento/ folder into pgvector using local/configured embeddings.",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["rag", "local-knowledge", "ollama", "pgvector", "vtx"],
    params={
        "tenant_id": Param("all", type="string", description="Subfolder tenant or 'all'."),
        "mock_embeddings": Param(False, type="boolean", description="Force deterministic local mock embeddings."),
    },
    default_args={
        "owner": "vtx-ai",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
    },
)
def rag_knowledge_folder_sync():
    @task
    def scan_knowledge_folder() -> list[dict[str, Any]]:
        ctx = get_current_context()
        tenant_id = str(ctx["params"]["tenant_id"])
        cfg = PipelineConfig.from_env()
        if error := check_knowledge_dir(cfg.knowledge_dir):
            raise AirflowFailException(error)
        docs = discover_local_knowledge(
            root_dir=cfg.knowledge_dir,
            default_tenant=cfg.default_tenant,
            tenant_filter=tenant_id,
        )
        if not docs:
            logger.warning(
                "Pasta de aprendizado %s sem arquivos suportados (%s)",
                cfg.knowledge_dir,
                ", ".join(LOCAL_SUPPORTED_EXTENSIONS),
            )
        logger.info("Scanned %s: %d file(s) for tenant='%s'", cfg.knowledge_dir, len(docs), tenant_id)
        return docs

    @task(max_active_tis_per_dag=2)
    def sync_single_file(doc: dict[str, Any]) -> dict[str, Any]:
        ctx = get_current_context()
        mock_flag = bool(ctx["params"]["mock_embeddings"])
        cfg = PipelineConfig.from_env()

        embedder = BatchEmbedder(
            api_key=cfg.openai_api_key,
            model=cfg.embedding_model,
            dimensions=cfg.embedding_dims,
            batch_size=cfg.embedding_batch_size,
            mock=mock_flag,
            provider=cfg.llm_provider,
            base_url=cfg.llm_base_url,
        )
        repo = VectorRepository(cfg.rag_db_url)

        raw_bytes = Path(doc["path"]).read_bytes()
        content_hash = compute_sha256(raw_bytes)

        if repo.hash_exists(
            doc["tenant_id"], content_hash, embedding_model=embedder.effective_model_name
        ):
            return {
                "tenant_id": doc["tenant_id"],
                "source_uri": doc["source_uri"],
                "status": "skipped",
                "chunks": 0,
            }

        chunks = chunk_document(raw_bytes, doc["filename"], cfg.chunk_size, cfg.chunk_overlap)
        if not chunks:
            return {
                "tenant_id": doc["tenant_id"],
                "source_uri": doc["source_uri"],
                "status": "empty",
                "chunks": 0,
            }

        embeddings = embedder.embed_texts([c.content for c in chunks])
        doc_id = repo.upsert_document(
            tenant_id=doc["tenant_id"],
            source_uri=doc["source_uri"],
            filename=doc["filename"],
            content_hash=content_hash,
            chunks=chunks,
            embeddings=embeddings,
            doc_metadata={
                "source_type": "local_folder",
                "relative_path": doc["relative_path"],
                "embedding_model": embedder.effective_model_name,
            },
        )
        logger.info("Synced %s -> doc_id=%s (%d chunks)", doc["source_uri"], doc_id, len(chunks))
        return {
            "tenant_id": doc["tenant_id"],
            "source_uri": doc["source_uri"],
            "status": "indexed",
            "doc_id": doc_id,
            "chunks": len(chunks),
        }

    @task
    def reconcile_deleted_files(
        docs: list[dict[str, Any]], results: list[dict[str, Any]]
    ) -> dict[str, int]:
        ctx = get_current_context()
        tenant_filter = str(ctx["params"]["tenant_id"])
        cfg = PipelineConfig.from_env()
        repo = VectorRepository(cfg.rag_db_url)

        by_tenant = plan_reconciliation(
            docs, tenant_filter, repo.list_local_tenants("file://conhecimento/")
        )
        if not by_tenant:
            logger.warning("Reconciliacao ignorada: nenhum arquivo encontrado na pasta, nada sera apagado")

        deleted_total = sum(
            repo.delete_missing_sources(tid, "file://conhecimento/", uris)
            for tid, uris in by_tenant.items()
        )
        summary = {
            "total_files": len(results),
            "indexed": sum(1 for r in results if r["status"] == "indexed"),
            "skipped": sum(1 for r in results if r["status"] == "skipped"),
            "deleted": deleted_total,
            "total_chunks": sum(r["chunks"] for r in results),
        }
        logger.info("Knowledge folder sync summary: %s", summary)
        return summary

    scanned = scan_knowledge_folder()
    synced = sync_single_file.expand(doc=scanned)
    reconcile_deleted_files(scanned, synced)


rag_knowledge_folder_sync()
