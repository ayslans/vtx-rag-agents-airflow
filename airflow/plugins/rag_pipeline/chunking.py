import hashlib
import re
from dataclasses import dataclass

import pymupdf


@dataclass(frozen=True)
class TextChunk:
    index: int
    content: str
    metadata: dict


def compute_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def extract_pages(data: bytes, filename: str) -> list[tuple[int, str]]:
    if filename.lower().endswith(".pdf"):
        with pymupdf.open(stream=data, filetype="pdf") as doc:
            return [(i + 1, page.get_text("text")) for i, page in enumerate(doc)]
    return [(1, data.decode("utf-8", errors="ignore"))]


def chunk_document(
    data: bytes,
    filename: str,
    chunk_size: int = 800,
    overlap: int = 120,
) -> list[TextChunk]:
    step = max(chunk_size - overlap, 1)
    chunks: list[TextChunk] = []
    idx = 0

    for page_num, raw_text in extract_pages(data, filename):
        clean = re.sub(r"\s+", " ", raw_text).strip()
        if not clean:
            continue
        for start in range(0, len(clean), step):
            segment = clean[start : start + chunk_size].strip()
            if not segment:
                continue
            chunks.append(
                TextChunk(
                    index=idx,
                    content=segment,
                    metadata={"filename": filename, "page": page_num, "char_start": start},
                )
            )
            idx += 1
            if start + chunk_size >= len(clean):
                break
    return chunks
