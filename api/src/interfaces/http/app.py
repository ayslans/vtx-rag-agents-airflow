import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from application.agent_service import RagAgentService
from infrastructure.airflow_client import AirflowRestClient
from infrastructure.config import Settings
from infrastructure.embeddings import AsyncEmbedder
from infrastructure.postgres_search import AsyncPgHybridSearchRepository
from interfaces.http.schemas import (
    ChatRequest,
    SearchHit,
    SearchRequest,
    SearchResponse,
    ThreadHistoryResponse,
    ThreadMessage,
    TriggerIngestionRequest,
)


async def _ensure_checkpoint_pruning_index(checkpoint_pool: AsyncConnectionPool) -> None:
    async with checkpoint_pool.connection() as conn:
        await conn.execute(
            """
            CREATE OR REPLACE FUNCTION agent_memory.extract_checkpoint_ts(cp JSONB)
            RETURNS TIMESTAMPTZ
            LANGUAGE sql
            IMMUTABLE
            STRICT
            PARALLEL SAFE
            AS $$ SELECT (cp->>'ts')::timestamptz; $$;
            """
        )
        await conn.execute(
            """
            CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_vtx_checkpoints_thread_ns_ts_desc
            ON agent_memory.checkpoints (
                thread_id,
                checkpoint_ns,
                agent_memory.extract_checkpoint_ts(checkpoint) DESC,
                checkpoint_id DESC
            );
            """
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()
    pool = await asyncpg.create_pool(dsn=settings.asyncpg_dsn, min_size=2, max_size=10)
    checkpoint_pool = AsyncConnectionPool(
        conninfo=settings.asyncpg_dsn,
        min_size=1,
        max_size=10,
        open=False,
        kwargs={
            "autocommit": True,
            "prepare_threshold": 0,
            "row_factory": dict_row,
            "options": "-c search_path=agent_memory,public",
        },
    )
    await checkpoint_pool.open()
    checkpointer = AsyncPostgresSaver(checkpoint_pool)
    await checkpointer.setup()
    await _ensure_checkpoint_pruning_index(checkpoint_pool)

    http_client = httpx.AsyncClient()
    embedder = AsyncEmbedder(
        api_key=settings.effective_api_key,
        model=settings.active_embedding_model,
        dimensions=settings.embedding_dimensions,
        mock=settings.use_mock_llm,
        provider=settings.active_provider,
        base_url=settings.effective_base_url,
    )
    search_repo = AsyncPgHybridSearchRepository(pool)
    airflow_client = AirflowRestClient(
        http_client=http_client,
        api_url=settings.airflow_api_url,
        username=settings.airflow_www_user,
        password=settings.airflow_www_password,
        dag_id=settings.airflow_dag_id,
    )

    app.state.settings = settings
    app.state.pool = pool
    app.state.checkpoint_pool = checkpoint_pool
    app.state.airflow = airflow_client
    app.state.agent_service = RagAgentService(
        embedder=embedder,
        search_repo=search_repo,
        airflow_client=airflow_client,
        openai_api_key=settings.effective_api_key,
        llm_model=settings.active_llm_model,
        use_mock=settings.use_mock_llm,
        checkpointer=checkpointer,
        llm_base_url=settings.effective_base_url,
        llm_provider=settings.active_provider,
        local_sync_dag_id=settings.airflow_local_sync_dag_id,
    )
    try:
        yield
    finally:
        await http_client.aclose()
        await checkpoint_pool.close()
        await pool.close()


app = FastAPI(title="VTX RAG Agents API", version="0.2.0", lifespan=lifespan)


def require_tenant(x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID")) -> str:
    tenant = (x_tenant_id or "").strip()
    if not tenant:
        raise HTTPException(status_code=400, detail="Header 'X-Tenant-ID' is required.")
    return tenant


def get_agent_service(request: Request) -> RagAgentService:
    return request.app.state.agent_service


@app.get("/health")
async def health(request: Request) -> dict[str, str | bool]:
    async with request.app.state.pool.acquire() as conn:
        await conn.fetchval("SELECT 1")
    cfg = request.app.state.settings
    return {
        "status": "ok",
        "provider": "mock" if cfg.use_mock_llm else cfg.active_provider,
        "llm_model": cfg.active_llm_model,
        "embedding_model": cfg.active_embedding_model,
        "mock_mode": cfg.use_mock_llm,
        "checkpointer": "postgres",
    }


@app.post("/v1/search", response_model=SearchResponse)
async def hybrid_search(
    body: SearchRequest,
    tenant_id: str = Depends(require_tenant),
    service: RagAgentService = Depends(get_agent_service),
) -> SearchResponse:
    chunks = await service.search(tenant_id=tenant_id, query=body.query, top_k=body.top_k)
    return SearchResponse(
        tenant_id=tenant_id,
        total=len(chunks),
        hits=[
            SearchHit(
                chunk_id=c.chunk_id,
                document_id=c.document_id,
                content=c.content,
                metadata=c.metadata,
                rrf_score=c.rrf_score,
            )
            for c in chunks
        ],
    )


@app.post("/v1/agent/chat")
async def agent_chat_sse(
    body: ChatRequest,
    tenant_id: str = Depends(require_tenant),
    service: RagAgentService = Depends(get_agent_service),
) -> StreamingResponse:
    async def event_stream() -> AsyncGenerator[str, None]:
        async for evt in service.stream_chat(
            tenant_id=tenant_id,
            message=body.message,
            top_k=body.top_k,
            thread_id=body.thread_id,
        ):
            data_json = json.dumps(evt.data, ensure_ascii=False)
            yield f"event: {evt.event}\ndata: {data_json}\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/v1/agent/threads/{thread_id}/history", response_model=ThreadHistoryResponse)
async def thread_history(
    thread_id: str,
    tenant_id: str = Depends(require_tenant),
    service: RagAgentService = Depends(get_agent_service),
) -> ThreadHistoryResponse:
    messages = await service.get_thread_history(tenant_id=tenant_id, thread_id=thread_id)
    return ThreadHistoryResponse(
        tenant_id=tenant_id,
        thread_id=thread_id,
        total_messages=len(messages),
        messages=[ThreadMessage(role=str(m["role"]), content=str(m["content"])) for m in messages],
    )


@app.post("/v1/ingestion/trigger")
async def trigger_ingestion(
    body: TriggerIngestionRequest,
    request: Request,
    tenant_id: str = Depends(require_tenant),
) -> dict:
    try:
        return await request.app.state.airflow.trigger_ingestion(
            tenant_id=tenant_id,
            mock_embeddings=body.mock_embeddings,
        )
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Airflow API error: {exc}") from exc
