import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.hitl import HITLOperator
from airflow.sdk import Asset, dag, get_current_context, task

from rag_pipeline.config import INDEXED_DOCUMENTS_ASSET, PipelineConfig
from rag_pipeline.enrichment import (
    REVIEW_FALLBACK,
    SUMMARY_FALLBACK,
    TOPICS_FALLBACK,
    EnrichmentAgents,
    build_review_request,
    documents_from_conf,
    flatten_asset_extras,
    is_publish_decision,
    merge_enrichment,
    partition_by_review,
    run_agent,
)
from rag_pipeline.repository import VectorRepository

logger = logging.getLogger(__name__)

INDEXED_DOCUMENTS = Asset(name=INDEXED_DOCUMENTS_ASSET)


def _agents(cfg: PipelineConfig, doc: dict[str, Any]) -> EnrichmentAgents:
    return EnrichmentAgents(cfg.openai_api_key, cfg.enrichment_model, cfg.enrichment_max_chars, mock=doc["mock"])


def _run(doc: dict[str, Any], agent: str, call: Callable[[], Any], fallback: dict[str, Any]) -> dict[str, Any]:
    ti = get_current_context()["ti"]
    out = run_agent(call, fallback, final_attempt=ti.try_number > ti.max_tries)
    if "error" in out:
        logger.warning("agente %s falhou para %s do tenant %s, enviado a revisao humana: %s",
                       agent, doc["doc_id"], doc["tenant_id"], out["error"])
    return out


def _save(item: dict[str, Any]) -> None:
    cfg = PipelineConfig.from_env()
    tenant_id, doc_id = item["tenant_id"], item["doc_id"]
    if not VectorRepository(cfg.rag_db_url).save_enrichment(tenant_id, doc_id, item["enrichment"]):
        logger.warning("documento %s do tenant %s nao encontrado, enriquecimento ignorado", doc_id, tenant_id)
        return
    logger.info("enriquecimento gravado para %s do tenant %s", doc_id, tenant_id)


@dag(
    dag_id="rag_document_enrichment",
    description="Enrich indexed documents with summary, topics and review agents; flagged ones need human approval.",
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
def rag_document_enrichment():
    @task
    def collect_documents() -> list[dict[str, Any]]:
        ctx = get_current_context()
        events = ctx["triggering_asset_events"].get(INDEXED_DOCUMENTS, [])
        # Run manual (backfill) nao tem evento de asset; o payload vem em dag_run.conf no mesmo formato.
        docs = flatten_asset_extras([e.extra for e in events]) if events else documents_from_conf(ctx["dag_run"].conf)
        logger.info("%d documento(s) para enriquecer", len(docs))
        return docs

    @task(max_active_tis_per_dag=4)
    def load_text(doc: dict[str, Any]) -> dict[str, Any]:
        cfg = PipelineConfig.from_env()
        text = VectorRepository(cfg.rag_db_url).fetch_document_text(
            doc["tenant_id"], doc["doc_id"], cfg.enrichment_max_chars
        )
        return {**doc, "text": text}

    # Reduces abaixo: indices que falharam chegam ausentes (verificado no 3.4.1); sem sucesso vira upstream_failed.
    # merge fica com all_success de proposito: um indice falho em summarize/classify/review derruba o merge
    # inteiro, por isso os agentes nunca falham na ultima tentativa (run_agent manda o documento ao HITL).
    @task(trigger_rule="all_done_min_one_success")
    def keep_with_text(loaded: list[dict[str, Any]]) -> list[dict[str, Any]]:
        present = []
        for doc in loaded:
            if not doc["text"]:
                logger.warning("documento %s do tenant %s sem texto, descartado", doc["doc_id"], doc["tenant_id"])
                continue
            present.append(doc)
        return present

    @task(max_active_tis_per_dag=4)
    def summarize(doc: dict[str, Any]) -> dict[str, Any]:
        agents = _agents(PipelineConfig.from_env(), doc)
        return _run(doc, "summarize", lambda: agents.summarize(doc["text"]), SUMMARY_FALLBACK)

    @task(max_active_tis_per_dag=4)
    def classify(doc: dict[str, Any]) -> dict[str, Any]:
        agents = _agents(PipelineConfig.from_env(), doc)
        return _run(doc, "classify", lambda: agents.classify(doc["text"]), TOPICS_FALLBACK)

    @task(max_active_tis_per_dag=4)
    def review(doc: dict[str, Any]) -> dict[str, Any]:
        agents = _agents(PipelineConfig.from_env(), doc)
        return _run(doc, "review", lambda: agents.review(doc["text"]), REVIEW_FALLBACK)

    @task
    def merge(parts: tuple) -> dict[str, Any]:
        doc, summary, topics, quality = parts
        cfg = PipelineConfig.from_env()
        label = "mock-deterministic" if _agents(cfg, doc).is_mock else cfg.enrichment_model
        return merge_enrichment(doc, summary, topics, quality, label)

    # Airflow 3 nao mapeia sobre chaves de multiple_outputs; cada lado da particao vira uma task.
    @task(trigger_rule="all_done_min_one_success")
    def auto_items(merged: list[dict[str, Any]]) -> list[dict[str, Any]]:
        items = partition_by_review(list(merged))["auto"]
        logger.info("%d documento(s) para publicacao direta", len(items))
        return items

    @task(trigger_rule="all_done_min_one_success")
    def review_items(merged: list[dict[str, Any]]) -> list[dict[str, Any]]:
        items = partition_by_review(list(merged))["review"]
        logger.info("%d documento(s) para revisao humana", len(items))
        return items

    @task
    def publish(item: dict[str, Any]) -> None:
        _save(item)

    @task
    def build_requests(item: dict[str, Any]) -> dict[str, str]:
        return build_review_request(item)

    @task
    def publish_reviewed(pair: tuple) -> None:
        item, decision = pair
        if not is_publish_decision(decision):
            logger.info("enriquecimento descartado para %s do tenant %s", item["doc_id"], item["tenant_id"])
            return
        _save(item)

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


rag_document_enrichment()
