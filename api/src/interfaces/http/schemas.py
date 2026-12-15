from typing import Any

from pydantic import BaseModel, Field


class SearchRequest(BaseModel):
    query: str = Field(..., min_length=2, max_length=1000)
    top_k: int = Field(default=5, ge=1, le=20)


class SearchHit(BaseModel):
    chunk_id: str
    document_id: str
    content: str
    metadata: dict[str, Any]
    rrf_score: float


class SearchResponse(BaseModel):
    tenant_id: str
    total: int
    hits: list[SearchHit]


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=2, max_length=2000)
    top_k: int = Field(default=5, ge=1, le=10)
    thread_id: str | None = Field(default=None, min_length=1, max_length=128)


class ChatCompletionMessage(BaseModel):
    role: str
    content: str | list[dict[str, Any]]


class ChatCompletionRequest(BaseModel):
    model: str = Field(..., max_length=128)
    messages: list[ChatCompletionMessage] = Field(..., min_length=1, max_length=200)
    stream: bool = False


class ThreadMessage(BaseModel):
    role: str
    content: str


class ThreadHistoryResponse(BaseModel):
    tenant_id: str
    thread_id: str
    total_messages: int
    messages: list[ThreadMessage]


class TriggerIngestionRequest(BaseModel):
    mock_embeddings: bool = True
