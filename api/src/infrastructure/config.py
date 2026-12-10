from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_database_url: str = "postgresql://vtx_app:vtx_app_secret@postgres:5432/vtx_rag"
    airflow_api_url: str = "http://airflow-webserver:8080/api/v1"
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

    @property
    def use_mock_llm(self) -> bool:
        return not self.openai_api_key or self.openai_api_key.startswith("sk-proj-replace")
