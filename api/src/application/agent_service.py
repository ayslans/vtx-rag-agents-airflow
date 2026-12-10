import asyncio
import json
from collections.abc import AsyncGenerator
from typing import Any

from openai import AsyncOpenAI

from domain.entities import AgentStreamEvent, RetrievedChunk
from domain.ports import AirflowTriggerPort, EmbeddingPort, VectorSearchPort

SYSTEM_PROMPT = (
    "Voce e o assistente tecnico VTX RAG. Responda exclusivamente com base nos trechos "
    "recuperados pela ferramenta retrieve_context e cite arquivo e pagina quando disponiveis. "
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


def _serialize_chunk(chunk: RetrievedChunk) -> dict[str, Any]:
    return {
        "chunk_id": chunk.chunk_id,
        "document_id": chunk.document_id,
        "filename": chunk.metadata.get("filename"),
        "page": chunk.metadata.get("page"),
        "rrf_score": round(chunk.rrf_score, 6),
        "preview": chunk.content[:180],
    }


class RagAgentService:
    def __init__(
        self,
        embedder: EmbeddingPort,
        search_repo: VectorSearchPort,
        airflow_client: AirflowTriggerPort,
        openai_api_key: str,
        llm_model: str,
        use_mock: bool,
    ) -> None:
        self._embedder = embedder
        self._search_repo = search_repo
        self._airflow = airflow_client
        self._llm_model = llm_model
        self._use_mock = use_mock
        self._llm = None if use_mock else AsyncOpenAI(api_key=openai_api_key)

    async def search(self, tenant_id: str, query: str, top_k: int = 5) -> list[RetrievedChunk]:
        query_vec = await self._embedder.embed_query(query)
        return await self._search_repo.hybrid_search(tenant_id, query, query_vec, top_k)

    async def stream_chat(
        self, tenant_id: str, message: str, top_k: int = 5
    ) -> AsyncGenerator[AgentStreamEvent, None]:
        if self._use_mock:
            async for event in self._stream_mock_agent(tenant_id, message, top_k):
                yield event
            return

        async for event in self._stream_openai_agent(tenant_id, message, top_k):
            yield event

    async def _stream_mock_agent(
        self, tenant_id: str, message: str, top_k: int
    ) -> AsyncGenerator[AgentStreamEvent, None]:
        lower = message.lower()
        if any(k in lower for k in ("reindex", "reprocess", "atualiz", "airflow")):
            yield AgentStreamEvent("status", {"step": "Disparando DAG no Apache Airflow..."})
            run = await self._airflow.trigger_ingestion(tenant_id=tenant_id, mock_embeddings=True)
            yield AgentStreamEvent("tool_result", {"tool": "trigger_reingestion", "result": run})
            text = f"Pipeline acionado no Airflow (run_id={run['dag_run_id']}, state={run['state']})."
            for word in text.split(" "):
                yield AgentStreamEvent("token", {"content": word + " "})
                await asyncio.sleep(0.01)
            yield AgentStreamEvent("done", {"mode": "mock", "tenant_id": tenant_id})
            return

        yield AgentStreamEvent("status", {"step": "Executando busca hibrida RRF com RLS..."})
        chunks = await self.search(tenant_id, message, top_k)
        yield AgentStreamEvent("sources", {"items": [_serialize_chunk(c) for c in chunks]})

        if not chunks:
            reply = f"Nenhum documento encontrado para o tenant '{tenant_id}'."
        else:
            top = chunks[0]
            fname = top.metadata.get("filename", "documento")
            page = top.metadata.get("page", 1)
            reply = (
                f"[Modo local] Contexto principal recuperado de {fname} (pagina {page}, "
                f"RRF={top.rrf_score:.4f}): {top.content}"
            )

        for word in reply.split(" "):
            yield AgentStreamEvent("token", {"content": word + " "})
            await asyncio.sleep(0.01)
        yield AgentStreamEvent("done", {"mode": "mock", "tenant_id": tenant_id})

    async def _stream_openai_agent(
        self, tenant_id: str, message: str, top_k: int
    ) -> AsyncGenerator[AgentStreamEvent, None]:
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": message},
        ]

        yield AgentStreamEvent("status", {"step": "Planejando chamadas de ferramentas..."})
        first = await self._llm.chat.completions.create(
            model=self._llm_model,
            messages=messages,
            tools=TOOLS_SCHEMA,
            tool_choice="auto",
        )
        assistant_msg = first.choices[0].message

        if assistant_msg.tool_calls:
            messages.append(assistant_msg.model_dump(exclude_none=True))
            for tc in assistant_msg.tool_calls:
                args = json.loads(tc.function.arguments or "{}")
                if tc.function.name == "retrieve_context":
                    yield AgentStreamEvent("status", {"step": "Consultando pgvector (HNSW + GIN/RRF)..."})
                    chunks = await self.search(tenant_id, args.get("query", message), args.get("top_k", top_k))
                    payload = [_serialize_chunk(c) | {"content": c.content} for c in chunks]
                    yield AgentStreamEvent("sources", {"items": [_serialize_chunk(c) for c in chunks]})
                elif tc.function.name == "trigger_reingestion":
                    yield AgentStreamEvent("status", {"step": "Acionando DAG no Apache Airflow..."})
                    payload = await self._airflow.trigger_ingestion(tenant_id=tenant_id)
                    yield AgentStreamEvent("tool_result", {"tool": "trigger_reingestion", "result": payload})
                else:
                    payload = {"error": f"Unknown tool: {tc.function.name}"}

                messages.append(
                    {"role": "tool", "tool_call_id": tc.id, "content": json.dumps(payload, ensure_ascii=False)}
                )

            stream = await self._llm.chat.completions.create(
                model=self._llm_model,
                messages=messages,
                stream=True,
            )
            async for chunk in stream:
                delta = chunk.choices[0].delta.content if chunk.choices else None
                if delta:
                    yield AgentStreamEvent("token", {"content": delta})
        elif assistant_msg.content:
            yield AgentStreamEvent("token", {"content": assistant_msg.content})

        yield AgentStreamEvent("done", {"mode": "openai", "tenant_id": tenant_id})
