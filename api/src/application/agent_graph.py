import json
import operator
from typing import Annotated, Any, Literal, TypedDict

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from openai import AsyncOpenAI

from domain.entities import RetrievedChunk
from domain.ports import AirflowTriggerPort, EmbeddingPort, VectorSearchPort

PLANNER_PROMPT = (
    "Voce e o planejador de um agente autonomo RAG local. Analise a pergunta e o historico e responda "
    "ESTRITAMENTE em JSON valido com as chaves: "
    '{"action": "retrieve_context" | "sync_knowledge" | "direct_answer", '
    '"search_query": "<consulta otimizada para busca hibrida>", '
    '"direct_reply": "<apenas se action=direct_answer>"}. '
    "Use 'sync_knowledge' quando o usuario pedir para sincronizar, ler ou reindexar a pasta conhecimento. "
    "Use 'retrieve_context' para qualquer pergunta factual ou sobre documentos."
)

EVALUATOR_PROMPT = (
    "Avalie se os trechos recuperados respondem de forma suficiente a pergunta do usuario. "
    'Responda ESTRITAMENTE em JSON valido: {"sufficient": true | false, '
    '"rewritten_query": "<nova consulta mais especifica se sufficient=false>"}.'
)

SYNTHESIZER_PROMPT = (
    "Voce e um assistente tecnico local baseado em documentos da pasta conhecimento/. "
    "Responda em portugues de forma direta, fundamentada exclusivamente nos trechos fornecidos, "
    "citando [arquivo | pagina] sempre que possivel. Se o contexto nao trouxer a resposta, "
    "informe explicitamente o que faltou sem inventar dados."
)

MAX_RETRIEVAL_ATTEMPTS = 2


class AgentState(TypedDict):
    messages: Annotated[list[dict[str, Any]], operator.add]
    tenant_id: str
    top_k: int
    intent: str
    search_query: str
    attempts: int
    sufficient: bool
    sources: list[dict[str, Any]]
    tool_result: dict[str, Any] | None


def _serialize_chunk(chunk: RetrievedChunk) -> dict[str, Any]:
    return {
        "chunk_id": chunk.chunk_id,
        "document_id": chunk.document_id,
        "filename": chunk.metadata.get("filename"),
        "page": chunk.metadata.get("page"),
        "rrf_score": round(chunk.rrf_score, 6),
        "preview": chunk.content[:180],
        "content": chunk.content,
    }


def _safe_json(raw: str | None) -> dict[str, Any]:
    try:
        return json.loads(raw or "{}")
    except json.JSONDecodeError:
        return {}


def build_rag_agent_graph(
    embedder: EmbeddingPort,
    search_repo: VectorSearchPort,
    airflow_client: AirflowTriggerPort,
    llm_client: AsyncOpenAI | None,
    llm_model: str,
    use_mock: bool,
    checkpointer: BaseCheckpointSaver,
    local_sync_dag_id: str = "rag_knowledge_folder_sync",
):
    async def router_node(state: AgentState) -> dict[str, Any]:
        last_message = str(state["messages"][-1]["content"])
        if use_mock or llm_client is None:
            lower = last_message.lower()
            if any(k in lower for k in ("reindex", "reprocess", "atualiz", "airflow", "sincroniz")):
                return {"intent": "trigger_reingestion", "search_query": last_message, "attempts": 0}
            return {"intent": "retrieve_context", "search_query": last_message, "attempts": 0}

        history = state["messages"][-10:]
        resp = await llm_client.chat.completions.create(
            model=llm_model,
            messages=[{"role": "system", "content": PLANNER_PROMPT}, *history],
            response_format={"type": "json_object"},
            temperature=0.0,
        )
        decision = _safe_json(resp.choices[0].message.content)
        action = str(decision.get("action", "retrieve_context"))

        if action == "sync_knowledge":
            return {"intent": "trigger_reingestion", "search_query": last_message, "attempts": 0}
        if action == "direct_answer" and decision.get("direct_reply"):
            return {
                "intent": "done",
                "attempts": 0,
                "messages": [{"role": "assistant", "content": str(decision["direct_reply"])}],
            }
        return {
            "intent": "retrieve_context",
            "search_query": str(decision.get("search_query") or last_message),
            "attempts": 0,
        }

    async def retrieve_context_node(state: AgentState) -> dict[str, Any]:
        query_vec = await embedder.embed_query(state["search_query"])
        chunks = await search_repo.hybrid_search(
            tenant_id=state["tenant_id"],
            query_text=state["search_query"],
            query_embedding=query_vec,
            match_count=state["top_k"],
        )
        seen = {item["chunk_id"]: item for item in state.get("sources", [])}
        for chunk in chunks:
            serialized = _serialize_chunk(chunk)
            seen[serialized["chunk_id"]] = serialized

        merged = sorted(seen.values(), key=lambda x: x["rrf_score"], reverse=True)[: state["top_k"]]
        return {"sources": merged, "attempts": state.get("attempts", 0) + 1}

    async def evaluate_context_node(state: AgentState) -> dict[str, Any]:
        if use_mock or llm_client is None or state.get("attempts", 0) >= MAX_RETRIEVAL_ATTEMPTS:
            return {"sufficient": True}

        question = str(state["messages"][-1]["content"])
        snippets = [
            {"filename": s.get("filename"), "page": s.get("page"), "content": s.get("content", "")[:500]}
            for s in state.get("sources", [])
        ]
        if not snippets:
            return {"sufficient": False, "search_query": question}

        resp = await llm_client.chat.completions.create(
            model=llm_model,
            messages=[
                {"role": "system", "content": EVALUATOR_PROMPT},
                {
                    "role": "user",
                    "content": json.dumps({"question": question, "snippets": snippets}, ensure_ascii=False),
                },
            ],
            response_format={"type": "json_object"},
            temperature=0.0,
        )
        verdict = _safe_json(resp.choices[0].message.content)
        sufficient = bool(verdict.get("sufficient", True))
        rewritten = str(verdict.get("rewritten_query") or "").strip()
        if not sufficient and rewritten and rewritten != state["search_query"]:
            return {"sufficient": False, "search_query": rewritten}
        return {"sufficient": True}

    async def trigger_reingestion_node(state: AgentState) -> dict[str, Any]:
        last_message = str(state["messages"][-1]["content"]).lower()
        target_dag = (
            local_sync_dag_id
            if any(k in last_message for k in ("pasta", "conhecimento", "local", "sincroniz"))
            else None
        )
        result = (
            await airflow_client.trigger_ingestion(
                tenant_id=state["tenant_id"], mock_embeddings=use_mock, dag_id=target_dag
            )
            if target_dag
            else await airflow_client.trigger_ingestion(
                tenant_id=state["tenant_id"], mock_embeddings=use_mock
            )
        )
        return {"tool_result": result}

    async def synthesize_node(state: AgentState) -> dict[str, Any]:
        turn_count = sum(1 for m in state["messages"] if m.get("role") == "user")
        if use_mock or llm_client is None:
            if state.get("tool_result"):
                run = state["tool_result"]
                answer = (
                    f"[Turno {turn_count}] Pipeline acionado no Airflow "
                    f"(run_id={run['dag_run_id']}, state={run['state']})."
                )
            elif state.get("sources"):
                top = state["sources"][0]
                fname = top.get("filename") or "documento"
                page = top.get("page") or 1
                answer = (
                    f"[Modo local | Turno {turn_count}] Contexto principal de {fname} "
                    f"(pagina {page}, RRF={top['rrf_score']:.4f}): {top['content']}"
                )
            else:
                answer = f"[Turno {turn_count}] Nenhum documento encontrado para o tenant '{state['tenant_id']}'."
            return {"messages": [{"role": "assistant", "content": answer}]}

        context_payload = (
            {"airflow_trigger": state["tool_result"]}
            if state.get("tool_result")
            else {"retrieved_chunks": state.get("sources", [])}
        )
        history = state["messages"][-10:]
        resp = await llm_client.chat.completions.create(
            model=llm_model,
            messages=[
                {"role": "system", "content": SYNTHESIZER_PROMPT},
                *history,
                {
                    "role": "system",
                    "content": f"Contexto recuperado (JSON): {json.dumps(context_payload, ensure_ascii=False)}",
                },
            ],
            temperature=0.2,
        )
        answer = resp.choices[0].message.content or "Nao foi possivel sintetizar a resposta."
        return {"messages": [{"role": "assistant", "content": answer}]}

    def route_after_router(state: AgentState) -> Literal["retrieve_context", "trigger_reingestion", "done"]:
        intent = state.get("intent", "retrieve_context")
        if intent == "trigger_reingestion":
            return "trigger_reingestion"
        if intent == "done":
            return "done"
        return "retrieve_context"

    def route_after_eval(state: AgentState) -> Literal["retrieve_context", "synthesize"]:
        return "synthesize" if state.get("sufficient", True) else "retrieve_context"

    workflow = StateGraph(AgentState)
    workflow.add_node("router", router_node)
    workflow.add_node("retrieve_context", retrieve_context_node)
    workflow.add_node("evaluate_context", evaluate_context_node)
    workflow.add_node("trigger_reingestion", trigger_reingestion_node)
    workflow.add_node("synthesize", synthesize_node)

    workflow.add_edge(START, "router")
    workflow.add_conditional_edges(
        "router",
        route_after_router,
        {
            "retrieve_context": "retrieve_context",
            "trigger_reingestion": "trigger_reingestion",
            "done": END,
        },
    )
    workflow.add_edge("retrieve_context", "evaluate_context")
    workflow.add_conditional_edges(
        "evaluate_context",
        route_after_eval,
        {"retrieve_context": "retrieve_context", "synthesize": "synthesize"},
    )
    workflow.add_edge("trigger_reingestion", "synthesize")
    workflow.add_edge("synthesize", END)

    return workflow.compile(checkpointer=checkpointer)
