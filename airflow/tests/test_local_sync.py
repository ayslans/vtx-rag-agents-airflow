import math
from pathlib import Path

from rag_pipeline.embeddings import align_dimensions
from rag_pipeline.local_sync import discover_local_knowledge


def test_discover_local_knowledge_maps_subfolders_to_tenants(tmp_path: Path) -> None:
    (tmp_path / "root_doc.md").write_text("# Raiz", encoding="utf-8")
    (tmp_path / ".hidden.md").write_text("ignorar", encoding="utf-8")
    (tmp_path / "image.png").write_bytes(b"png")

    finance = tmp_path / "financeiro"
    finance.mkdir()
    (finance / "balanco.txt").write_text("Receita 2026", encoding="utf-8")

    all_docs = discover_local_knowledge(str(tmp_path), default_tenant="local")
    assert len(all_docs) == 2

    by_name = {d["filename"]: d for d in all_docs}
    assert by_name["root_doc.md"]["tenant_id"] == "local"
    assert by_name["root_doc.md"]["source_uri"] == "file://conhecimento/root_doc.md"
    assert by_name["balanco.txt"]["tenant_id"] == "financeiro"
    assert by_name["balanco.txt"]["source_uri"] == "file://conhecimento/financeiro/balanco.txt"

    filtered = discover_local_knowledge(str(tmp_path), tenant_filter="financeiro")
    assert [d["filename"] for d in filtered] == ["balanco.txt"]


def test_align_dimensions_preserves_cosine_similarity() -> None:
    vec_a = align_dimensions([0.6, 0.8], target_dims=1536)
    vec_b = align_dimensions([0.8, 0.6], target_dims=1536)

    assert len(vec_a) == 1536
    assert len(vec_b) == 1536
    assert math.isclose(math.sqrt(sum(x * x for x in vec_a)), 1.0, rel_tol=1e-6)
    cosine_padded = sum(a * b for a, b in zip(vec_a, vec_b, strict=True))
    assert math.isclose(cosine_padded, 0.96, rel_tol=1e-6)
