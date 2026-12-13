from types import SimpleNamespace

import pytest

from rag_pipeline.curation import (
    REVIEW_FALLBACK,
    SUMMARY_FALLBACK,
    TOPICS_FALLBACK,
    CurationAgents,
    DocumentSummary,
    DocumentTopics,
    QualityReview,
    build_decision,
    build_indexed_event,
    build_not_curated_decision,
    build_published_decision,
    build_review_request,
    build_reviewed_decision,
    documents_from_conf,
    flatten_asset_extras,
    hitl_decision_source,
    is_publish_decision,
    merge_curation,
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


@pytest.mark.parametrize("key", ["", "sk-proj-replace-me"])
def test_agents_refuse_missing_or_placeholder_key(key):
    with pytest.raises(ValueError, match="OPENAI_API_KEY"):
        CurationAgents(api_key=key, model="m")


def test_empty_text_never_calls_llm():
    fake = _FakeOpenAI(parsed=DocumentSummary(summary="x"))
    a = CurationAgents(api_key="sk-real", model="m", client=fake)
    assert a.summarize("").summary == ""
    assert a.classify("").topics == []
    assert a.review("").confidence == 0.0
    assert fake.calls == []


def test_real_path_truncates_text_and_requests_structured_output():
    fake = _FakeOpenAI(parsed=DocumentTopics(topics=["a"]))
    a = CurationAgents(api_key="sk-real", model="gpt-x", max_chars=10, client=fake)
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
    out = merge_curation(
        {"tenant_id": "t", "doc_id": "d"},
        {"summary": "s" * 500},
        {"topics": list("abcdefg")},
        {"contains_pii": False, "confidence": 1.7, "notes": ""},
        "gpt-x",
    )
    assert len(out["curation"]["summary"]) == 280
    assert out["curation"]["topics"] == list("abcde")
    assert out["curation"]["review"]["confidence"] == 1.0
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
    out = merge_curation(
        {"tenant_id": "t", "doc_id": "d"},
        {**SUMMARY_FALLBACK, "error": "RuntimeError: rate limit"},
        {"topics": ["a"]},
        {"contains_pii": False, "confidence": 0.95, "notes": "ok"},
        "gpt-x",
    )
    assert out["needs_review"] is True
    assert "falha do agente: RuntimeError: rate limit" in out["curation"]["review"]["notes"]


def test_build_indexed_event_keeps_only_indexed():
    results = [
        {"tenant_id": "t1", "status": "indexed", "doc_id": "d1", "key": "k", "chunks": 3},
        {"tenant_id": "t1", "status": "skipped", "key": "k2", "chunks": 0},
    ]
    assert build_indexed_event(results) == {"documents": [{"tenant_id": "t1", "doc_id": "d1"}]}


def test_flatten_asset_extras_dedupes_across_events():
    e1 = {"documents": [{"tenant_id": "t", "doc_id": "d1"}]}
    # chave legada "mock" de eventos antigos e ignorada
    e2 = {"documents": [{"tenant_id": "t", "doc_id": "d1"}, {"tenant_id": "t", "doc_id": "d2"}], "mock": True}
    assert flatten_asset_extras([e1, e2]) == [{"tenant_id": "t", "doc_id": "d1"}, {"tenant_id": "t", "doc_id": "d2"}]
    assert flatten_asset_extras([{}]) == []


def test_partition_by_review():
    items = [{"doc_id": "a", "needs_review": False}, {"doc_id": "b", "needs_review": True}]
    assert partition_by_review(items) == {"auto": [items[0]], "review": [items[1]]}


def test_real_path_refusal_raises_clear_error():
    a = CurationAgents(api_key="sk-real", model="m", client=_FakeOpenAI(parsed=None))
    with pytest.raises(ValueError, match="resposta do modelo sem saida estruturada"):
        a.summarize("texto qualquer")


def test_real_review_keeps_regex_pii_floor():
    fake = _FakeOpenAI(parsed=QualityReview(contains_pii=False, confidence=1.0, notes="ok"))
    a = CurationAgents(api_key="sk-real", model="m", client=fake)
    out = a.review("contato: ana@exemplo.com")
    assert out.contains_pii is True and out.confidence == 1.0


def test_build_review_request_carries_document_context():
    item = {
        "tenant_id": "tenant_alpha",
        "doc_id": "doc-1",
        "curation": {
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
    conf = {"documents": [{"tenant_id": "t", "doc_id": "d1"}, {"tenant_id": "t", "doc_id": "d1"}]}
    assert documents_from_conf(conf) == [{"tenant_id": "t", "doc_id": "d1"}]
    assert documents_from_conf({}) == []
    assert documents_from_conf(None) == []


def test_is_publish_decision_defaults_to_discard():
    assert is_publish_decision({"chosen_options": ["Publicar"]})
    assert not is_publish_decision({"chosen_options": ["Descartar"]})
    assert not is_publish_decision({})
    assert not is_publish_decision(None)


def test_build_decision_maps_review_fields() -> None:
    item = {
        "tenant_id": "t1",
        "doc_id": "d1",
        "curation": {"review": {"contains_pii": True, "confidence": 0.4, "notes": "falha do agente: X"}, "model": "m"},
    }
    got = build_decision(
        item, "run1", "human_review", "discarded", "timeout", "2026-01-02T00:00:00+00:00", "2026-01-01T00:00:00+00:00"
    )
    assert got == {
        "run_id": "run1",
        "tenant_id": "t1",
        "document_id": "d1",
        "route": "human_review",
        "decision": "discarded",
        "decision_source": "timeout",
        "contains_pii": True,
        "confidence": 0.4,
        "agent_error": True,
        "review_requested_at": "2026-01-01T00:00:00+00:00",
        "decided_at": "2026-01-02T00:00:00+00:00",
        "model": "m",
    }


def test_build_decision_without_agent_error_or_review_request() -> None:
    item = {
        "tenant_id": "t1",
        "doc_id": "d1",
        "curation": {"review": {"contains_pii": False, "confidence": 0.9, "notes": ""}, "model": "m"},
    }
    got = build_decision(item, "run1", "automatic", "published", "policy", "2026-01-02T00:00:00+00:00")
    assert got["agent_error"] is False
    assert got["review_requested_at"] is None


def test_build_not_curated_decision() -> None:
    got = build_not_curated_decision({"tenant_id": "t1", "doc_id": "d1"}, "run1", "2026-01-02T00:00:00+00:00")
    assert got == {
        "run_id": "run1",
        "tenant_id": "t1",
        "document_id": "d1",
        "route": "not_curated",
        "decision": "skipped_no_text",
        "decision_source": "policy",
        "contains_pii": None,
        "confidence": None,
        "agent_error": False,
        "review_requested_at": None,
        "decided_at": "2026-01-02T00:00:00+00:00",
        "model": None,
    }


@pytest.mark.parametrize(
    ("output", "expected"),
    [
        (None, "unknown"),
        ({}, "unknown"),
        ({"chosen_options": []}, "unknown"),
        ({"chosen_options": ["Descartar"], "responded_by_user": None}, "timeout"),
        ({"chosen_options": ["Publicar"], "responded_by_user": {"id": "1", "name": "ana"}}, "operator"),
        ({"chosen_options": ["Descartar"], "responded_by_user": {"id": "1", "name": "ana"}}, "operator"),
    ],
)
def test_hitl_decision_source(output: dict | None, expected: str) -> None:
    assert hitl_decision_source(output) == expected


_ITEM = {
    "tenant_id": "t1",
    "doc_id": "d1",
    "curation": {"review": {"contains_pii": False, "confidence": 0.9, "notes": ""}, "model": "m"},
    "review_requested_at": "2026-01-01T00:00:00+00:00",
}
_NOW = "2026-01-02T00:00:00+00:00"
_HUMAN = {"chosen_options": ["Publicar"], "responded_by_user": {"id": "1", "name": "ana"}}
_TIMEOUT = {"chosen_options": ["Descartar"], "responded_by_user": None}


def test_published_decision_skipped_when_not_saved() -> None:
    assert build_published_decision(_ITEM, "r", False, _NOW) is None
    assert build_published_decision(_ITEM, "r", True, _NOW)["decision"] == "published"


def test_reviewed_decision_not_saved_publish_records_nothing() -> None:
    assert build_reviewed_decision(_ITEM, "r", False, _HUMAN, _NOW) is None


def test_reviewed_decision_published_is_operator() -> None:
    got = build_reviewed_decision(_ITEM, "r", True, _HUMAN, _NOW)
    assert (got["decision"], got["decision_source"], got["route"]) == ("published", "operator", "human_review")
    assert got["review_requested_at"] == _ITEM["review_requested_at"]


def test_reviewed_decision_discarded_timeout() -> None:
    got = build_reviewed_decision(_ITEM, "r", False, _TIMEOUT, _NOW)
    assert (got["decision"], got["decision_source"]) == ("discarded", "timeout")
