import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.hitl import HITLOperator
from airflow.sdk import Asset, dag, get_current_context, task

from rag_pipeline.config import CURATED_DOCUMENTS_ASSET, INDEXED_DOCUMENTS_ASSET, PipelineConfig
from rag_pipeline.curation import (
    REVIEW_FALLBACK,
    SUMMARY_FALLBACK,
    TOPICS_FALLBACK,
    CurationAgents,
    build_not_curated_decision,
    build_published_decision,
    build_review_request,
    build_reviewed_decision,
    documents_from_conf,
    flatten_asset_extras,
    is_publish_decision,
    merge_curation,
    partition_by_review,
    run_agent,
)
from rag_pipeline.repository import VectorRepository

logger = logging.getLogger(__name__)

INDEXED_DOCUMENTS = Asset(name=INDEXED_DOCUMENTS_ASSET)
CURATED_DOCUMENTS = Asset(name=CURATED_DOCUMENTS_ASSET)


def _agents(cfg: PipelineConfig) -> CurationAgents:
    return CurationAgents(cfg.openai_api_key, cfg.curation_model, cfg.curation_max_chars)


def _run(doc: dict[str, Any], agent: str, call: Callable[[], Any], fallback: dict[str, Any]) -> dict[str, Any]:
    ti = get_current_context()["ti"]
    out = run_agent(call, fallback, final_attempt=ti.try_number > ti.max_tries)
    if "error" in out:
        logger.warning("agente %s falhou para %s do tenant %s, enviado a revisao humana: %s",
                       agent, doc["doc_id"], doc["tenant_id"], out["error"])
    return out


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _record(decision: dict[str, Any] | None, item: dict[str, Any]) -> None:
    if decision is None:
        logger.warning("decisao nao gravada para %s do tenant %s: documento ausente na hora de publicar",
                       item["doc_id"], item["tenant_id"])
        return
    VectorRepository(PipelineConfig.from_env().rag_db_url).record_curation_decision(decision)


def _save(item: dict[str, Any]) -> bool:
    cfg = PipelineConfig.from_env()
    tenant_id, doc_id = item["tenant_id"], item["doc_id"]
    if not VectorRepository(cfg.rag_db_url).save_curation(tenant_id, doc_id, item["curation"]):
        logger.warning("documento %s do tenant %s nao encontrado, curadoria ignorada", doc_id, tenant_id)
        return False
    logger.info("curadoria gravada para %s do tenant %s", doc_id, tenant_id)
    return True


@dag(
    dag_id="rag_document_curation",
    description="Curate indexed documents with summary, topics and review agents; flagged ones need human approval.",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=[INDEXED_DOCUMENTS],
    is_paused_upon_creation=False,
    catchup=False,
    max_active_runs=1,
    tags=["rag", "agents", "hitl", "vtx"],
    default_args={
        "owner": "vtx-ai",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=5),
    },
)
def rag_document_curation():
    @task
    def collect_documents() -> list[dict[str, Any]]:
        ctx = get_current_context()
        events = ctx["triggering_asset_events"].get(INDEXED_DOCUMENTS, [])
        # Run manual (backfill) nao tem evento de asset; o payload vem em dag_run.conf no mesmo formato.
        docs = flatten_asset_extras([e.extra for e in events]) if events else documents_from_conf(ctx["dag_run"].conf)
        logger.info("%d documento(s) para curar", len(docs))
        return docs

    @task(max_active_tis_per_dag=4)
    def load_text(doc: dict[str, Any]) -> dict[str, Any]:
        cfg = PipelineConfig.from_env()
        text = VectorRepository(cfg.rag_db_url).fetch_document_text(
            doc["tenant_id"], doc["doc_id"], cfg.curation_max_chars
        )
        return {**doc, "text": text}

    # Reduces abaixo: indices que falharam chegam ausentes (verificado no 3.4.1); sem sucesso vira upstream_failed.
    # merge fica com all_success de proposito: um indice falho em summarize/classify/review derruba o merge
    # inteiro, por isso os agentes nunca falham na ultima tentativa (run_agent manda o documento ao HITL).
    @task(trigger_rule="all_done_min_one_success")
    def keep_with_text(loaded: list[dict[str, Any]]) -> list[dict[str, Any]]:
        present = []
        run_id = get_current_context()["run_id"]
        for doc in loaded:
            if not doc["text"]:
                logger.warning("documento %s do tenant %s sem texto, descartado", doc["doc_id"], doc["tenant_id"])
                try:
                    _record(build_not_curated_decision(doc, run_id, _now()), doc)
                except Exception:
                    logger.exception("falha ao gravar decisao not_curated de %s do tenant %s",
                                     doc["doc_id"], doc["tenant_id"])
                continue
            present.append(doc)
        return present

    @task(max_active_tis_per_dag=4)
    def summarize(doc: dict[str, Any]) -> dict[str, Any]:
        agents = _agents(PipelineConfig.from_env())
        return _run(doc, "summarize", lambda: agents.summarize(doc["text"]), SUMMARY_FALLBACK)

    @task(max_active_tis_per_dag=4)
    def classify(doc: dict[str, Any]) -> dict[str, Any]:
        agents = _agents(PipelineConfig.from_env())
        return _run(doc, "classify", lambda: agents.classify(doc["text"]), TOPICS_FALLBACK)

    @task(max_active_tis_per_dag=4)
    def review(doc: dict[str, Any]) -> dict[str, Any]:
        agents = _agents(PipelineConfig.from_env())
        return _run(doc, "review", lambda: agents.review(doc["text"]), REVIEW_FALLBACK)

    @task
    def merge(parts: tuple) -> dict[str, Any]:
        doc, summary, topics, quality = parts
        return merge_curation(doc, summary, topics, quality, PipelineConfig.from_env().curation_model)

    # Airflow 3 nao mapeia sobre chaves de multiple_outputs; cada lado da particao vira uma task.
    @task(trigger_rule="all_done_min_one_success")
    def auto_items(merged: list[dict[str, Any]]) -> list[dict[str, Any]]:
        items = partition_by_review(list(merged))["auto"]
        logger.info("%d documento(s) para publicacao direta", len(items))
        return items

    @task(trigger_rule="all_done_min_one_success")
    def review_items(merged: list[dict[str, Any]]) -> list[dict[str, Any]]:
        requested_at = _now()
        items = [{**i, "review_requested_at": requested_at} for i in partition_by_review(list(merged))["review"]]
        logger.info("%d documento(s) para revisao humana", len(items))
        return items

    @task(outlets=[CURATED_DOCUMENTS])
    def publish(item: dict[str, Any]) -> None:
        saved = _save(item)
        _record(build_published_decision(item, get_current_context()["run_id"], saved, _now()), item)

    @task
    def build_requests(item: dict[str, Any]) -> dict[str, str]:
        return build_review_request(item)

    @task(outlets=[CURATED_DOCUMENTS])
    def publish_reviewed(pair: tuple) -> None:
        item, hitl_output = pair
        published = is_publish_decision(hitl_output)
        saved = _save(item) if published else False
        if not published:
            logger.info("curadoria descartada para %s do tenant %s", item["doc_id"], item["tenant_id"])
        _record(build_reviewed_decision(item, get_current_context()["run_id"], saved, hitl_output, _now()), item)

    docs = collect_documents()
    loaded = load_text.expand(doc=docs)
    present = keep_with_text(loaded)
    summaries = summarize.expand(doc=present)
    topics = classify.expand(doc=present)
    reviews = review.expand(doc=present)
    merged = merge.expand(parts=present.zip(summaries, topics, reviews))
    publish.expand(item=auto_items(merged))
    flagged = review_items(merged)
    requests = build_requests.expand(item=flagged)
    human_review = HITLOperator.partial(
        task_id="human_review",
        options=["Publicar", "Descartar"],
        defaults=["Descartar"],
        response_timeout=timedelta(hours=24),
    ).expand_kwargs(requests)
    publish_reviewed.expand(pair=flagged.zip(human_review.output))


rag_document_curation()
