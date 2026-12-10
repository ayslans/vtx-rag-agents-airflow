import hashlib
import math
import struct

from openai import AsyncOpenAI


class AsyncEmbedder:
    def __init__(self, api_key: str, model: str, dimensions: int, mock: bool) -> None:
        self._model = model
        self._dimensions = dimensions
        self._mock = mock
        self._client = None if mock else AsyncOpenAI(api_key=api_key)

    @property
    def is_mock(self) -> bool:
        return self._mock

    async def embed_query(self, text: str) -> list[float]:
        if self._mock:
            return self._mock_vector(text)
        resp = await self._client.embeddings.create(
            model=self._model,
            input=text,
            dimensions=self._dimensions,
        )
        return resp.data[0].embedding

    def _mock_vector(self, text: str) -> list[float]:
        values: list[float] = []
        seed = text.encode("utf-8")
        counter = 0
        while len(values) < self._dimensions:
            digest = hashlib.sha256(seed + counter.to_bytes(4, "big")).digest()
            values.extend(x / 2147483648.0 for x in struct.unpack("8i", digest))
            counter += 1
        vec = values[: self._dimensions]
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [v / norm for v in vec]
