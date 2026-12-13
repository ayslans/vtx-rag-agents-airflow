from typing import Any

from openai import OpenAI

from rag_pipeline.config import require_openai_key


class BatchEmbedder:
    def __init__(
        self,
        api_key: str,
        model: str,
        dimensions: int,
        batch_size: int = 64,
        client: Any | None = None,
    ) -> None:
        self._model = model
        self._dimensions = dimensions
        self._batch_size = batch_size
        self._client = client or OpenAI(api_key=require_openai_key(api_key))

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        vectors: list[list[float]] = []
        for i in range(0, len(texts), self._batch_size):
            batch = texts[i : i + self._batch_size]
            resp = self._client.embeddings.create(
                model=self._model,
                input=batch,
                dimensions=self._dimensions,
            )
            vectors.extend(item.embedding for item in sorted(resp.data, key=lambda d: d.index))
        return vectors
