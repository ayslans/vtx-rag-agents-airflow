import re
from collections.abc import Callable
from typing import Any

from openai import OpenAI
from pydantic import BaseModel

from rag_pipeline.config import require_openai_key

SUMMARY_MAX_CHARS = 280
MAX_TOPICS = 5
MIN_CONFIDENCE = 0.6
PUBLISH_OPTION = "Publicar"

SUMMARY_PROMPT = (
    "Voce resume documentos corporativos em portugues. Responda com um resumo objetivo "
    f"de no maximo {SUMMARY_MAX_CHARS} caracteres, sem inventar fatos."
)
TOPICS_PROMPT = (
    f"Voce classifica documentos corporativos. Responda com no maximo {MAX_TOPICS} topicos curtos, "
    "em minusculas, do mais para o menos relevante."
)
REVIEW_PROMPT = (
    "Voce revisa a qualidade de documentos. Indique se ha dados pessoais (e-mail, CPF, telefone, endereco), "
    "sua confianca de 0 a 1 de que o documento esta pronto para publicacao e notas curtas em portugues."
)

_EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")
_CPF = re.compile(r"\d{3}\.\d{3}\.\d{3}-\d{2}")


class DocumentSummary(BaseModel):
    summary: str


class DocumentTopics(BaseModel):
    topics: list[str]


class QualityReview(BaseModel):
    contains_pii: bool
    confidence: float
    notes: str


class CurationAgents:
    def __init__(
        self,
        api_key: str,
        model: str,
        max_chars: int = 12000,
        client: Any | None = None,
    ) -> None:
        self._model = model
        self._max_chars = max_chars
        self._client = client or OpenAI(api_key=require_openai_key(api_key))

    def summarize(self, text: str) -> DocumentSummary:
        if not text.strip():
            return DocumentSummary(summary="")
        return self._ask(SUMMARY_PROMPT, text, DocumentSummary)

    def classify(self, text: str) -> DocumentTopics:
        if not text.strip():
            return DocumentTopics(topics=[])
        return self._ask(TOPICS_PROMPT, text, DocumentTopics)

    def review(self, text: str) -> QualityReview:
        if not text.strip():
            return QualityReview(contains_pii=False, confidence=0.0, notes="")
        pii = bool(_EMAIL.search(text) or _CPF.search(text))
        parsed = self._ask(REVIEW_PROMPT, text, QualityReview)
        # O regex e um piso: o LLM pode deixar passar e-mail ou CPF, nunca o contrario.
        return parsed.model_copy(update={"contains_pii": parsed.contains_pii or pii})

    def _ask(self, system: str, text: str, model_cls: type[BaseModel]) -> Any:
        resp = self._client.chat.completions.parse(
            model=self._model,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": text[: self._max_chars]},
            ],
            response_format=model_cls,
        )
        parsed = resp.choices[0].message.parsed
        if parsed is None:
            raise ValueError("resposta do modelo sem saida estruturada")
        return parsed


SUMMARY_FALLBACK = {"summary": ""}
TOPICS_FALLBACK = {"topics": []}
REVIEW_FALLBACK = {"contains_pii": False, "confidence": 0.0, "notes": ""}


def run_agent(call: Callable[[], BaseModel], fallback: dict, final_attempt: bool) -> dict:
    # Ate a ultima tentativa o erro sobe (retry do Airflow); depois vira fallback marcado,
    # porque uma task mapeada falha derruba o merge inteiro e perde o lote de todos os tenants.
    try:
        return call().model_dump()
    except Exception as exc:
        if not final_attempt:
            raise
        return {**fallback, "error": f"{type(exc).__name__}: {exc}"[:200]}


def needs_human_review(review: dict) -> bool:
    return bool(review["contains_pii"]) or review["confidence"] < MIN_CONFIDENCE


def merge_curation(doc: dict, summary: dict, topics: dict, review: dict, model_label: str) -> dict:
    errors = [f"falha do agente: {p['error']}" for p in (summary, topics, review) if p.get("error")]
    normalized = {
        "contains_pii": bool(review["contains_pii"]),
        "confidence": min(1.0, max(0.0, float(review["confidence"]))),
        "notes": "; ".join(n for n in [review.get("notes", ""), *errors] if n),
    }
    return {
        "tenant_id": doc["tenant_id"],
        "doc_id": doc["doc_id"],
        "needs_review": needs_human_review(normalized) or bool(errors),
        "curation": {
            "summary": summary["summary"][:SUMMARY_MAX_CHARS],
            "topics": topics["topics"][:MAX_TOPICS],
            "review": normalized,
            "model": model_label,
        },
    }


def build_indexed_event(results: list[dict]) -> dict:
    documents = [
        {"tenant_id": r["tenant_id"], "doc_id": r["doc_id"]} for r in results if r.get("status") == "indexed"
    ]
    return {"documents": documents}


def flatten_asset_extras(extras: list[dict]) -> list[dict]:
    seen: set[tuple[str, str]] = set()
    items: list[dict] = []
    for extra in extras:
        for doc in extra.get("documents", []):
            key = (doc["tenant_id"], doc["doc_id"])
            if key in seen:
                continue
            seen.add(key)
            items.append({"tenant_id": doc["tenant_id"], "doc_id": doc["doc_id"]})
    return items


def documents_from_conf(conf: dict | None) -> list[dict]:
    return flatten_asset_extras([conf or {}])


def partition_by_review(items: list[dict]) -> dict:
    return {
        "auto": [i for i in items if not i["needs_review"]],
        "review": [i for i in items if i["needs_review"]],
    }


def build_review_request(item: dict) -> dict:
    e = item["curation"]
    return {
        "subject": f"Revisar documento {item['doc_id']} do tenant {item['tenant_id']}",
        "body": (
            f"Tenant: {item['tenant_id']}\n"
            f"Documento: {item['doc_id']}\n"
            f"Resumo: {e['summary']}\n"
            f"Topicos: {', '.join(e['topics'])}\n"
            f"Dados pessoais: {'sim' if e['review']['contains_pii'] else 'nao'}\n"
            f"Confianca: {e['review']['confidence']}\n"
            f"Notas: {e['review']['notes']}"
        ),
    }


def is_publish_decision(hitl_output: dict | None) -> bool:
    return PUBLISH_OPTION in ((hitl_output or {}).get("chosen_options") or [])


def build_decision(
    item: dict,
    run_id: str,
    route: str,
    decision: str,
    decision_source: str,
    decided_at: str,
    review_requested_at: str | None = None,
) -> dict:
    curation = item["curation"]
    review = curation["review"]
    return {
        "run_id": run_id,
        "tenant_id": item["tenant_id"],
        "document_id": item["doc_id"],
        "route": route,
        "decision": decision,
        "decision_source": decision_source,
        "contains_pii": review["contains_pii"],
        "confidence": review["confidence"],
        "agent_error": "falha do agente" in review["notes"],
        "review_requested_at": review_requested_at,
        "decided_at": decided_at,
        "model": curation["model"],
    }


def build_not_curated_decision(doc: dict, run_id: str, decided_at: str) -> dict:
    return {
        "run_id": run_id,
        "tenant_id": doc["tenant_id"],
        "document_id": doc["doc_id"],
        "route": "not_curated",
        "decision": "skipped_no_text",
        "decision_source": "policy",
        "contains_pii": None,
        "confidence": None,
        "agent_error": False,
        "review_requested_at": None,
        "decided_at": decided_at,
        "model": None,
    }


def hitl_decision_source(hitl_output: dict | None) -> str:
    # 3.4.1: resposta humana traz responded_by_user {id, name}; o default de timeout vem com ele None.
    out = hitl_output or {}
    if not out.get("chosen_options"):
        return "unknown"
    return "operator" if out.get("responded_by_user") else "timeout"


def build_published_decision(item: dict, run_id: str, saved: bool, decided_at: str) -> dict | None:
    # Documento sumiu entre a curadoria e a gravacao: sem linha, para nao inflar metricas.
    return build_decision(item, run_id, "automatic", "published", "policy", decided_at) if saved else None


def build_reviewed_decision(
    item: dict, run_id: str, saved: bool, hitl_output: dict | None, decided_at: str
) -> dict | None:
    published = is_publish_decision(hitl_output)
    if published and not saved:
        return None
    source = "operator" if published else hitl_decision_source(hitl_output)
    return build_decision(
        item, run_id, "human_review", "published" if published else "discarded", source, decided_at,
        item.get("review_requested_at"),
    )
