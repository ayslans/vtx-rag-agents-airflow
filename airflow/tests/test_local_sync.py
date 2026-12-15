import math
from pathlib import Path

from rag_pipeline.embeddings import align_dimensions
from rag_pipeline.local_sync import check_knowledge_dir, discover_local_knowledge, plan_reconciliation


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


def test_check_knowledge_dir_reports_missing(tmp_path: Path) -> None:
    assert "nao existe" in check_knowledge_dir(str(tmp_path / "ausente"))


def test_check_knowledge_dir_reports_file_instead_of_dir(tmp_path: Path) -> None:
    f = tmp_path / "arquivo.md"
    f.write_text("x", encoding="utf-8")
    assert "nao e um diretorio" in check_knowledge_dir(str(f))


def test_check_knowledge_dir_accepts_readable_dir(tmp_path: Path) -> None:
    assert check_knowledge_dir(str(tmp_path)) is None


def test_plan_reconciliation_skips_when_no_files() -> None:
    assert plan_reconciliation([], tenant_filter="financeiro", known_tenants=["financeiro"]) == {}
    assert plan_reconciliation([], tenant_filter="all", known_tenants=["financeiro"]) == {}


def test_plan_reconciliation_groups_uris_and_keeps_filtered_tenant() -> None:
    docs = [{"tenant_id": "local", "source_uri": "file://conhecimento/a.md"}]
    assert plan_reconciliation(docs, tenant_filter="all", known_tenants=[]) == {
        "local": ["file://conhecimento/a.md"]
    }
    assert plan_reconciliation(docs, tenant_filter="financeiro", known_tenants=[]) == {
        "local": ["file://conhecimento/a.md"],
        "financeiro": [],
    }


def test_plan_reconciliation_includes_known_tenant_without_files() -> None:
    docs = [{"tenant_id": "local", "source_uri": "file://conhecimento/a.md"}]
    plan = plan_reconciliation(docs, tenant_filter="all", known_tenants=["local", "financeiro"])
    assert plan == {"local": ["file://conhecimento/a.md"], "financeiro": []}


def test_plan_reconciliation_known_tenants_respect_filter() -> None:
    docs = [{"tenant_id": "local", "source_uri": "file://conhecimento/a.md"}]
    plan = plan_reconciliation(docs, tenant_filter="local", known_tenants=["local", "financeiro"])
    assert plan == {"local": ["file://conhecimento/a.md"]}


def test_align_dimensions_preserves_cosine_similarity() -> None:
    vec_a = align_dimensions([0.6, 0.8], target_dims=1536)
    vec_b = align_dimensions([0.8, 0.6], target_dims=1536)

    assert len(vec_a) == 1536
    assert len(vec_b) == 1536
    assert math.isclose(math.sqrt(sum(x * x for x in vec_a)), 1.0, rel_tol=1e-6)
    cosine_padded = sum(a * b for a, b in zip(vec_a, vec_b, strict=True))
    assert math.isclose(cosine_padded, 0.96, rel_tol=1e-6)
