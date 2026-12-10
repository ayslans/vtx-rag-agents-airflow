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


class TriggerIngestionRequest(BaseModel):
    mock_embeddings: bool = True
