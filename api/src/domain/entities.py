from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RetrievedChunk:
    chunk_id: str
    document_id: str
    content: str
    metadata: dict[str, Any]
    rrf_score: float


@dataclass(frozen=True)
class AgentStreamEvent:
    event: str
    data: dict[str, Any]
