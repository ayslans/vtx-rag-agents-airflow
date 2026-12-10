import math

import pymupdf

from rag_pipeline.chunking import chunk_document, compute_sha256
from rag_pipeline.embeddings import BatchEmbedder


def _make_pdf(pages: list[str]) -> bytes:
    doc = pymupdf.open()
    for text in pages:
        page = doc.new_page()
        page.insert_text((50, 72), text)
    return doc.tobytes()


def test_compute_sha256_is_deterministic() -> None:
    payload = b"vtx-rag-airflow-dedup"
    digest_a = compute_sha256(payload)
    digest_b = compute_sha256(payload)

    assert digest_a == digest_b
    assert len(digest_a) == 64
    assert digest_a != compute_sha256(b"other-content")


def test_chunk_document_markdown_applies_overlap_and_metadata() -> None:
    text = ("A" * 60 + " " + "B" * 60 + " " + "C" * 60).encode("utf-8")
    chunks = chunk_document(text, filename="guia.md", chunk_size=80, overlap=20)

    assert len(chunks) >= 3
    assert [c.index for c in chunks] == list(range(len(chunks)))
    assert all(c.metadata["filename"] == "guia.md" and c.metadata["page"] == 1 for c in chunks)
    assert chunks[1].metadata["char_start"] == 60


def test_chunk_document_pdf_preserves_page_numbers() -> None:
    pdf_bytes = _make_pdf(["Conteudo da pagina um.", "Conteudo da pagina dois."])
    chunks = chunk_document(pdf_bytes, filename="manual.pdf", chunk_size=500, overlap=50)

    assert len(chunks) == 2
    assert chunks[0].metadata["page"] == 1
    assert "pagina um" in chunks[0].content
    assert chunks[1].metadata["page"] == 2
    assert "pagina dois" in chunks[1].content


def test_batch_embedder_mock_returns_unit_normalized_vectors() -> None:
    embedder = BatchEmbedder(api_key="", model="text-embedding-3-small", dimensions=64, mock=True)
    vecs = embedder.embed_texts(["arquitetura rag", "arquitetura rag", "isolamento rls"])

    assert embedder.is_mock is True
    assert len(vecs) == 3
    assert all(len(v) == 64 for v in vecs)
    assert vecs[0] == vecs[1]
    assert vecs[0] != vecs[2]

    norm = math.sqrt(sum(x * x for x in vecs[0]))
    assert math.isclose(norm, 1.0, rel_tol=1e-6)
