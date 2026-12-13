from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PLACEHOLDER_KEY_PREFIX = "sk-proj-replace"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_database_url: str = "postgresql://vtx_app:vtx_app_secret@postgres:5432/vtx_rag"
    airflow_api_url: str = "http://airflow-apiserver:8080"
    airflow_www_user: str = "admin"
    airflow_www_password: str = "admin"
    airflow_dag_id: str = "rag_minio_pgvector_ingestion"

    openai_api_key: str = ""
    embedding_model: str = "text-embedding-3-small"
    embedding_dimensions: int = 1536
    llm_model: str = "gpt-4o-mini"
    log_level: str = "INFO"

    @property
    def asyncpg_dsn(self) -> str:
        return self.app_database_url.replace("postgresql+asyncpg://", "postgresql://")

    @field_validator("openai_api_key")
    @classmethod
    def _require_real_key(cls, value: str) -> str:
        if not value or value.startswith(PLACEHOLDER_KEY_PREFIX):
            raise ValueError("OPENAI_API_KEY ausente ou placeholder: a API exige uma chave real")
        return value
