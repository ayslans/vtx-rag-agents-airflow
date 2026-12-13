import os
from dataclasses import dataclass

INDEXED_DOCUMENTS_ASSET = "rag_indexed_documents"
CURATED_DOCUMENTS_ASSET = "rag_curated_documents"
PLACEHOLDER_KEY_PREFIX = "sk-proj-replace"


def require_openai_key(api_key: str) -> str:
    if not api_key or api_key.startswith(PLACEHOLDER_KEY_PREFIX):
        raise ValueError("OPENAI_API_KEY ausente ou placeholder: o pipeline exige uma chave real")
    return api_key


@dataclass(frozen=True)
class PipelineConfig:
    rag_db_url: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    openai_api_key: str
    embedding_model: str
    embedding_dims: int
    chunk_size: int = 800
    chunk_overlap: int = 120
    embedding_batch_size: int = 64
    curation_model: str = "gpt-4o-mini"
    curation_max_chars: int = 12000

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        raw_url = os.environ["RAG_DATABASE_URL"]
        return cls(
            rag_db_url=raw_url.replace("postgresql+psycopg2://", "postgresql://"),
            minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=os.environ["MINIO_ROOT_USER"],
            minio_secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            minio_bucket=os.environ.get("MINIO_BUCKET_RAW", "raw-documents"),
            openai_api_key=os.environ.get("OPENAI_API_KEY", ""),
            embedding_model=os.environ.get("EMBEDDING_MODEL", "text-embedding-3-small"),
            embedding_dims=int(os.environ.get("EMBEDDING_DIMENSIONS", "1536")),
            curation_model=os.environ.get("CURATION_MODEL", "gpt-4o-mini"),
            curation_max_chars=int(os.environ.get("CURATION_MAX_CHARS", "12000")),
        )
