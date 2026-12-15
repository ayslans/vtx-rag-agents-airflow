import asyncio
from collections.abc import AsyncGenerator
from typing import Any
from uuid import uuid4

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.memory import MemorySaver
from openai import AsyncOpenAI

from application.agent_graph import build_rag_agent_graph
from domain.entities import AgentStreamEvent, RetrievedChunk
from domain.ports import AirflowTriggerPort, EmbeddingPort, VectorSearchPort


class RagAgentService:
    def __init__(
        self,
        embedder: EmbeddingPort,
        search_repo: VectorSearchPort,
        airflow_client: AirflowTriggerPort,
        openai_api_key: str,
        llm_model: str,
        use_mock: bool,
        checkpointer: BaseCheckpointSaver | None = None,
        llm_base_url: str | None = None,
        llm_provider: str = "openai",
        local_sync_dag_id: str = "rag_knowledge_folder_sync",
    ) -> None:
        self._embedder = embedder
        self._search_repo = search_repo
        self._use_mock = use_mock
        self._provider = "mock" if use_mock else llm_provider.lower()
        self._llm = None if use_mock else AsyncOpenAI(api_key=openai_api_key, base_url=llm_base_url)
        self._checkpointer = checkpointer or MemorySaver()
        self._graph = build_rag_agent_graph(
            embedder=embedder,
            search_repo=search_repo,
            airflow_client=airflow_client,
            llm_client=self._llm,
            llm_model=llm_model,
            use_mock=use_mock,
            checkpointer=self._checkpointer,
            local_sync_dag_id=local_sync_dag_id,
        )

    @staticmethod
    def _scope_thread_id(tenant_id: str, thread_id: str) -> str:
        return f"{tenant_id}:{thread_id}"

    async def search(self, tenant_id: str, query: str, top_k: int = 5) -> list[RetrievedChunk]:
        query_vec = await self._embedder.embed_query(query)
        return await self._search_repo.hybrid_search(tenant_id, query, query_vec, top_k)

    async def get_thread_history(self, tenant_id: str, thread_id: str) -> list[dict[str, Any]]:
        config = {"configurable": {"thread_id": self._scope_thread_id(tenant_id, thread_id)}}
        snapshot = await self._graph.aget_state(config)
        values = snapshot.values if snapshot and snapshot.values else {}
        return list(values.get("messages", []))

    async def stream_chat(
        self,
        tenant_id: str,
        message: str,
        top_k: int = 5,
        thread_id: str | None = None,
    ) -> AsyncGenerator[AgentStreamEvent, None]:
        resolved_thread = (thread_id or "").strip() or str(uuid4())
        config = {"configurable": {"thread_id": self._scope_thread_id(tenant_id, resolved_thread)}}
        initial_input = {
            "messages": [{"role": "user", "content": message}],
            "tenant_id": tenant_id,
            "top_k": top_k,
            "intent": "",
            "search_query": message,
            "attempts": 0,
            "sufficient": False,
            "sources": [],
            "tool_result": None,
        }

        yield AgentStreamEvent(
            "status", {"step": "Iniciando agente autonomo LangGraph...", "thread_id": resolved_thread}
        )

        async for update in self._graph.astream(initial_input, config=config, stream_mode="updates"):
            for node_name, delta in update.items():
                if node_name == "router":
                    intent = delta.get("intent")
                    if intent == "done" and delta.get("messages"):
                        reply = str(delta["messages"][-1]["content"])
                        for word in reply.split(" "):
                            yield AgentStreamEvent("token", {"content": word + " "})
                            await asyncio.sleep(0.01)
                    else:
                        step_label = (
                            "Acionando sincronizacao no Apache Airflow..."
                            if intent == "trigger_reingestion"
                            else f"Buscando contexto em pgvector: '{delta.get('search_query', '')}'"
                        )
                        yield AgentStreamEvent("status", {"step": step_label})

                elif node_name == "retrieve_context":
                    public_sources = [
                        {k: v for k, v in item.items() if k != "content"}
                        for item in delta.get("sources", [])
                    ]
                    yield AgentStreamEvent("sources", {"items": public_sources})

                elif node_name == "evaluate_context" and not delta.get("sufficient", True):
                    yield AgentStreamEvent(
                        "status",
                        {"step": f"Contexto insuficiente; refinando busca para '{delta.get('search_query', '')}'..."},
                    )

                elif node_name == "trigger_reingestion":
                    yield AgentStreamEvent(
                        "tool_result",
                        {"tool": "trigger_reingestion", "result": delta.get("tool_result")},
                    )

                elif node_name == "synthesize" and delta.get("messages"):
                    reply = str(delta["messages"][-1]["content"])
                    for word in reply.split(" "):
                        yield AgentStreamEvent("token", {"content": word + " "})
                        await asyncio.sleep(0.01)

        yield AgentStreamEvent(
            "done",
            {
                "mode": self._provider,
                "tenant_id": tenant_id,
                "thread_id": resolved_thread,
            },
        )
