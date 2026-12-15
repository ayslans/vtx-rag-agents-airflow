from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_database_url: str = "postgresql://vtx_app:vtx_app_secret@postgres:5432/vtx_rag"
    airflow_api_url: str = "http://airflow-webserver:8080/api/v1"
    airflow_www_user: str = "admin"
    airflow_www_password: str = "admin"
    airflow_dag_id: str = "rag_minio_pgvector_ingestion"
    airflow_local_sync_dag_id: str = "rag_knowledge_folder_sync"

    knowledge_dir: str = "/opt/airflow/conhecimento"
    default_tenant: str = "local"
    openai_compat_api_key: str = ""

    llm_provider: str = "mock"
    llm_base_url: str = "http://host.docker.internal:11434/v1"
    ollama_llm_model: str = "qwen2.5:7b"
    ollama_embedding_model: str = "nomic-embed-text"

    openai_api_key: str = ""
    embedding_model: str = "text-embedding-3-small"
    embedding_dimensions: int = 1536
    llm_model: str = "gpt-4o-mini"
    log_level: str = "INFO"

    @property
    def asyncpg_dsn(self) -> str:
        return self.app_database_url.replace("postgresql+asyncpg://", "postgresql://")

    @property
    def active_provider(self) -> str:
        return self.llm_provider.strip().lower()

    @property
    def active_llm_model(self) -> str:
        return self.ollama_llm_model if self.active_provider == "ollama" else self.llm_model

    @property
    def active_embedding_model(self) -> str:
        return self.ollama_embedding_model if self.active_provider == "ollama" else self.embedding_model

    @property
    def effective_api_key(self) -> str:
        return "ollama" if self.active_provider == "ollama" else self.openai_api_key

    @property
    def effective_base_url(self) -> str | None:
        return self.llm_base_url if self.active_provider == "ollama" else None

    @property
    def use_mock_llm(self) -> bool:
        if self.active_provider == "mock":
            return True
        if self.active_provider == "ollama":
            return False
        return not self.openai_api_key or self.openai_api_key.startswith("sk-proj-replace")
