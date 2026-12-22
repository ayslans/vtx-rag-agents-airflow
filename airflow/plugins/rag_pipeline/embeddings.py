import hashlib
import math
import struct

from openai import OpenAI


def align_dimensions(vec: list[float], target_dims: int) -> list[float]:
    if len(vec) == target_dims:
        return vec
    aligned = vec[:target_dims] if len(vec) > target_dims else vec + [0.0] * (target_dims - len(vec))
    norm = math.sqrt(sum(v * v for v in aligned)) or 1.0
    return [v / norm for v in aligned]


class BatchEmbedder:
    def __init__(
        self,
        api_key: str,
        model: str,
        dimensions: int,
        batch_size: int = 32,
        mock: bool = False,
        provider: str = "openai",
        base_url: str | None = None,
    ) -> None:
        self._model = model
        self._dimensions = dimensions
        self._batch_size = batch_size
        self._provider = provider.lower()

        if mock or self._provider == "mock":
            self._mock = True
            self._client = None
        elif self._provider == "ollama":
            self._mock = False
            self._client = OpenAI(base_url=base_url or "http://host.docker.internal:11434/v1", api_key="ollama")
        else:
            self._mock = not api_key or api_key.startswith("sk-proj-replace")
            self._client = None if self._mock else OpenAI(api_key=api_key, base_url=base_url or None)

    @property
    def is_mock(self) -> bool:
        return self._mock

    @property
    def effective_model_name(self) -> str:
        return "mock-deterministic" if self._mock else f"{self._provider}:{self._model}"

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        if self._mock or self._client is None:
            return [self._mock_vector(text) for text in texts]

        vectors: list[list[float]] = []
        for i in range(0, len(texts), self._batch_size):
            batch = texts[i : i + self._batch_size]
            kwargs: dict = {"model": self._model, "input": batch}
            if self._provider != "ollama":
                kwargs["dimensions"] = self._dimensions
            resp = self._client.embeddings.create(**kwargs)
            ordered = sorted(resp.data, key=lambda d: d.index)
            vectors.extend(align_dimensions(item.embedding, self._dimensions) for item in ordered)
        return vectors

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
