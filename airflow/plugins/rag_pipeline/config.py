import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineConfig:
    rag_db_url: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    llm_provider: str
    llm_base_url: str
    openai_api_key: str
    embedding_model: str
    embedding_dims: int
    knowledge_dir: str
    default_tenant: str
    chunk_size: int = 800
    chunk_overlap: int = 120
    embedding_batch_size: int = 32

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        raw_url = os.environ["RAG_DATABASE_URL"]
        provider = os.environ.get("LLM_PROVIDER", "mock").strip().lower()
        emb_model = (
            os.environ.get("OLLAMA_EMBEDDING_MODEL", "nomic-embed-text")
            if provider == "ollama"
            else os.environ.get("EMBEDDING_MODEL", "text-embedding-3-small")
        )
        return cls(
            rag_db_url=raw_url.replace("postgresql+psycopg2://", "postgresql://"),
            minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=os.environ["MINIO_ROOT_USER"],
            minio_secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            minio_bucket=os.environ.get("MINIO_BUCKET_RAW", "raw-documents"),
            llm_provider=provider,
            llm_base_url=os.environ.get("LLM_BASE_URL", "http://host.docker.internal:11434/v1"),
            openai_api_key=os.environ.get("OPENAI_API_KEY", ""),
            embedding_model=emb_model,
            embedding_dims=int(os.environ.get("EMBEDDING_DIMENSIONS", "1536")),
            knowledge_dir=os.environ.get("KNOWLEDGE_DIR", "/opt/airflow/conhecimento"),
            default_tenant=os.environ.get("DEFAULT_TENANT", "local"),
        )
