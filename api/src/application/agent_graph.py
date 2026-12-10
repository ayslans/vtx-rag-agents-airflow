import json
import operator
from typing import Annotated, Any, Literal, TypedDict

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from openai import AsyncOpenAI

from domain.entities import RetrievedChunk
from domain.ports import AirflowTriggerPort, EmbeddingPort, VectorSearchPort

SYSTEM_PROMPT = (
    "Voce e o assistente tecnico VTX RAG. Use o historico da conversa e responda com base "
    "nos trechos recuperados pela ferramenta retrieve_context, citando arquivo e pagina. "
    "Se o usuario pedir para reindexar ou atualizar documentos, acione trigger_reingestion."
)

TOOLS_SCHEMA: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "retrieve_context",
            "description": "Executa busca hibrida (vetorial HNSW + lexical GIN/RRF) na base do tenant.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                    "top_k": {"type": "integer", "minimum": 1, "maximum": 10},
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "trigger_reingestion",
            "description": "Dispara a DAG do Apache Airflow para reindexar documentos do tenant atual.",
            "parameters": {"type": "object", "properties": {}},
        },
    },
]


class AgentState(TypedDict):
    messages: Annotated[list[dict[str, Any]], operator.add]
    tenant_id: str
    top_k: int
    intent: str
    search_query: str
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


def build_rag_agent_graph(
    embedder: EmbeddingPort,
    search_repo: VectorSearchPort,
    airflow_client: AirflowTriggerPort,
    llm_client: AsyncOpenAI | None,
    llm_model: str,
    use_mock: bool,
    checkpointer: BaseCheckpointSaver,
):
    async def router_node(state: AgentState) -> dict[str, Any]:
        last_message = str(state["messages"][-1]["content"])
        if use_mock or llm_client is None:
            lower = last_message.lower()
            if any(k in lower for k in ("reindex", "reprocess", "atualiz", "airflow")):
                return {"intent": "trigger_reingestion", "search_query": last_message}
            return {"intent": "retrieve_context", "search_query": last_message}

        history = state["messages"][-12:]
        resp = await llm_client.chat.completions.create(
            model=llm_model,
            messages=[{"role": "system", "content": SYSTEM_PROMPT}, *history],
            tools=TOOLS_SCHEMA,
            tool_choice="auto",
        )
        msg = resp.choices[0].message
        if msg.tool_calls:
            tc = msg.tool_calls[0]
            args = json.loads(tc.function.arguments or "{}")
            if tc.function.name == "trigger_reingestion":
                return {"intent": "trigger_reingestion", "search_query": last_message}
            return {
                "intent": "retrieve_context",
                "search_query": str(args.get("query", last_message)),
                "top_k": int(args.get("top_k", state["top_k"])),
            }

        direct_reply = msg.content or "Nao foi possivel gerar uma resposta."
        return {"intent": "done", "messages": [{"role": "assistant", "content": direct_reply}]}

    async def retrieve_context_node(state: AgentState) -> dict[str, Any]:
        query_vec = await embedder.embed_query(state["search_query"])
        chunks = await search_repo.hybrid_search(
            tenant_id=state["tenant_id"],
            query_text=state["search_query"],
            query_embedding=query_vec,
            match_count=state["top_k"],
        )
        return {"sources": [_serialize_chunk(c) for c in chunks]}

    async def trigger_reingestion_node(state: AgentState) -> dict[str, Any]:
        result = await airflow_client.trigger_ingestion(
            tenant_id=state["tenant_id"],
            mock_embeddings=use_mock,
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
        history = state["messages"][-12:]
        resp = await llm_client.chat.completions.create(
            model=llm_model,
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                *history,
                {
                    "role": "system",
                    "content": f"Resultados das ferramentas (JSON): {json.dumps(context_payload, ensure_ascii=False)}",
                },
            ],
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

    workflow = StateGraph(AgentState)
    workflow.add_node("router", router_node)
    workflow.add_node("retrieve_context", retrieve_context_node)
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
    workflow.add_edge("retrieve_context", "synthesize")
    workflow.add_edge("trigger_reingestion", "synthesize")
    workflow.add_edge("synthesize", END)

    return workflow.compile(checkpointer=checkpointer)
