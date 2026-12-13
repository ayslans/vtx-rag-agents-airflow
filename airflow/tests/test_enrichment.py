from types import SimpleNamespace

import pytest

from rag_pipeline.enrichment import (
    REVIEW_FALLBACK,
    SUMMARY_FALLBACK,
    TOPICS_FALLBACK,
    DocumentSummary,
    DocumentTopics,
    EnrichmentAgents,
    QualityReview,
    build_indexed_event,
    build_review_request,
    documents_from_conf,
    flatten_asset_extras,
    is_publish_decision,
    merge_enrichment,
    needs_human_review,
    partition_by_review,
    run_agent,
)


class _FakeOpenAI:
    def __init__(self, parsed):
        self.calls: list[dict] = []
        self._parsed = parsed
        self.chat = SimpleNamespace(completions=SimpleNamespace(parse=self._parse))

    def _parse(self, **kwargs):
        self.calls.append(kwargs)
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(parsed=self._parsed))])


def test_agents_are_mock_without_real_key():
    assert EnrichmentAgents(api_key="sk-proj-replace-me", model="m").is_mock


def test_mock_summary_is_deterministic_and_capped():
    a = EnrichmentAgents(api_key="", model="m")
    text = "palavra " * 200
    assert a.summarize(text) == a.summarize(text)
    assert len(a.summarize(text).summary) <= 280


def test_mock_topics_are_top_five_frequent_words():
    a = EnrichmentAgents(api_key="", model="m")
    # regra: palavras com 5+ letras, minusculas, ordem (-contagem, palavra)
    text = "Tenant tenant tenant tenant airflow airflow airflow pgvector pgvector hybrid chunk de de de"
    assert a.classify(text).topics == ["tenant", "airflow", "pgvector", "chunk", "hybrid"]


def test_mock_review_flags_email_and_cpf():
    a = EnrichmentAgents(api_key="", model="m")
    assert a.review("contato: ana@exemplo.com").contains_pii
    assert a.review("CPF 123.456.789-09").contains_pii
    assert not a.review("texto sem dados pessoais").contains_pii
    assert a.review("qualquer").confidence == 0.9


def test_empty_text_never_calls_llm():
    fake = _FakeOpenAI(parsed=DocumentSummary(summary="x"))
    a = EnrichmentAgents(api_key="sk-real", model="m", client=fake)
    assert a.summarize("").summary == ""
    assert a.classify("").topics == []
    assert a.review("").confidence == 0.0
    assert fake.calls == []


def test_real_path_truncates_text_and_requests_structured_output():
    fake = _FakeOpenAI(parsed=DocumentTopics(topics=["a"]))
    a = EnrichmentAgents(api_key="sk-real", model="gpt-x", max_chars=10, client=fake)
    a.classify("0123456789ABCDEF")
    call = fake.calls[0]
    assert call["model"] == "gpt-x"
    assert call["response_format"] is DocumentTopics
    assert "0123456789" in call["messages"][-1]["content"]
    assert "A" not in call["messages"][-1]["content"]


def test_needs_human_review_thresholds():
    assert needs_human_review({"contains_pii": True, "confidence": 1.0})
    assert needs_human_review({"contains_pii": False, "confidence": 0.59})
    assert not needs_human_review({"contains_pii": False, "confidence": 0.6})


def test_merge_normalizes_llm_output():
    out = merge_enrichment(
        {"tenant_id": "t", "doc_id": "d"},
        {"summary": "s" * 500},
        {"topics": list("abcdefg")},
        {"contains_pii": False, "confidence": 1.7, "notes": ""},
        "gpt-x",
    )
    assert len(out["enrichment"]["summary"]) == 280
    assert out["enrichment"]["topics"] == list("abcde")
    assert out["enrichment"]["review"]["confidence"] == 1.0
    assert out["needs_review"] is False and out["tenant_id"] == "t" and out["doc_id"] == "d"


def _boom():
    raise RuntimeError("rate limit")


def test_run_agent_returns_dump_on_success():
    assert run_agent(lambda: DocumentTopics(topics=["a"]), TOPICS_FALLBACK, final_attempt=True) == {"topics": ["a"]}


def test_run_agent_reraises_before_last_attempt():
    with pytest.raises(RuntimeError):
        run_agent(_boom, SUMMARY_FALLBACK, final_attempt=False)


def test_run_agent_falls_back_on_last_attempt():
    out = run_agent(_boom, REVIEW_FALLBACK, final_attempt=True)
    assert out["confidence"] == 0.0 and out["contains_pii"] is False
    assert out["error"] == "RuntimeError: rate limit"


def test_merge_sends_failed_agent_to_human_review():
    out = merge_enrichment(
        {"tenant_id": "t", "doc_id": "d"},
        {**SUMMARY_FALLBACK, "error": "RuntimeError: rate limit"},
        {"topics": ["a"]},
        {"contains_pii": False, "confidence": 0.95, "notes": "ok"},
        "gpt-x",
    )
    assert out["needs_review"] is True
    assert "falha do agente: RuntimeError: rate limit" in out["enrichment"]["review"]["notes"]


def test_build_indexed_event_keeps_only_indexed():
    results = [
        {"tenant_id": "t1", "status": "indexed", "doc_id": "d1", "key": "k", "chunks": 3},
        {"tenant_id": "t1", "status": "skipped", "key": "k2", "chunks": 0},
    ]
    assert build_indexed_event(results, mock=True) == {"documents": [{"tenant_id": "t1", "doc_id": "d1"}], "mock": True}


def test_flatten_asset_extras_dedupes_across_events():
    e1 = {"documents": [{"tenant_id": "t", "doc_id": "d1"}], "mock": True}
    e2 = {"documents": [{"tenant_id": "t", "doc_id": "d1"}, {"tenant_id": "t", "doc_id": "d2"}], "mock": False}
    assert flatten_asset_extras([e1, e2]) == [
        {"tenant_id": "t", "doc_id": "d1", "mock": True},
        {"tenant_id": "t", "doc_id": "d2", "mock": False},
    ]
    assert flatten_asset_extras([{}]) == []


def test_partition_by_review():
    items = [{"doc_id": "a", "needs_review": False}, {"doc_id": "b", "needs_review": True}]
    assert partition_by_review(items) == {"auto": [items[0]], "review": [items[1]]}


def test_real_path_refusal_raises_clear_error():
    a = EnrichmentAgents(api_key="sk-real", model="m", client=_FakeOpenAI(parsed=None))
    with pytest.raises(ValueError, match="resposta do modelo sem saida estruturada"):
        a.summarize("texto qualquer")


def test_real_review_keeps_regex_pii_floor():
    fake = _FakeOpenAI(parsed=QualityReview(contains_pii=False, confidence=1.0, notes="ok"))
    a = EnrichmentAgents(api_key="sk-real", model="m", client=fake)
    out = a.review("contato: ana@exemplo.com")
    assert out.contains_pii is True and out.confidence == 1.0


def test_build_review_request_carries_document_context():
    item = {
        "tenant_id": "tenant_alpha",
        "doc_id": "doc-1",
        "enrichment": {
            "summary": "resumo curto",
            "topics": ["airflow", "pgvector"],
            "review": {"contains_pii": True, "confidence": 0.4, "notes": "email"},
        },
    }
    req = build_review_request(item)
    assert "tenant_alpha" in req["subject"] and "doc-1" in req["subject"]
    for value in ("tenant_alpha", "doc-1", "resumo curto", "airflow, pgvector"):
        assert value in req["body"]


def test_documents_from_conf_flattens_manual_backfill():
    conf = {"documents": [{"tenant_id": "t", "doc_id": "d1"}, {"tenant_id": "t", "doc_id": "d1"}], "mock": True}
    assert documents_from_conf(conf) == [{"tenant_id": "t", "doc_id": "d1", "mock": True}]
    assert documents_from_conf({}) == []
    assert documents_from_conf(None) == []


def test_is_publish_decision_defaults_to_discard():
    assert is_publish_decision({"chosen_options": ["Publicar"]})
    assert not is_publish_decision({"chosen_options": ["Descartar"]})
    assert not is_publish_decision({})
    assert not is_publish_decision(None)
