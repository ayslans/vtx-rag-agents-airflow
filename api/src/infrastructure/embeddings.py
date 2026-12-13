from typing import Any

from openai import AsyncOpenAI


class AsyncEmbedder:
    def __init__(self, api_key: str, model: str, dimensions: int, client: Any | None = None) -> None:
        self._model = model
        self._dimensions = dimensions
        self._client = client or AsyncOpenAI(api_key=api_key)

    async def embed_query(self, text: str) -> list[float]:
        resp = await self._client.embeddings.create(
            model=self._model,
            input=text,
            dimensions=self._dimensions,
        )
        return resp.data[0].embedding
