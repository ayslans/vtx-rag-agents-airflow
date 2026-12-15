import hashlib
import math
import struct

from openai import AsyncOpenAI


def align_dimensions(vec: list[float], target_dims: int) -> list[float]:
    if len(vec) == target_dims:
        return vec
    aligned = vec[:target_dims] if len(vec) > target_dims else vec + [0.0] * (target_dims - len(vec))
    norm = math.sqrt(sum(v * v for v in aligned)) or 1.0
    return [v / norm for v in aligned]


class AsyncEmbedder:
    def __init__(
        self,
        api_key: str,
        model: str,
        dimensions: int,
        mock: bool,
        provider: str = "openai",
        base_url: str | None = None,
    ) -> None:
        self._model = model
        self._dimensions = dimensions
        self._mock = mock
        self._provider = provider.lower()
        self._client = None if mock else AsyncOpenAI(api_key=api_key, base_url=base_url)

    @property
    def is_mock(self) -> bool:
        return self._mock

    async def embed_query(self, text: str) -> list[float]:
        if self._mock or self._client is None:
            return self._mock_vector(text)
        kwargs: dict = {"model": self._model, "input": text}
        if self._provider != "ollama":
            kwargs["dimensions"] = self._dimensions
        resp = await self._client.embeddings.create(**kwargs)
        return align_dimensions(resp.data[0].embedding, self._dimensions)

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
