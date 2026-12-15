import asyncio
import json
import re
import secrets
import time
from collections.abc import AsyncGenerator
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import StreamingResponse

from application.agent_service import RagAgentService
from infrastructure.config import Settings
from infrastructure.knowledge_tenants import list_tenants
from interfaces.http.deps import get_agent_service, get_settings
from interfaces.http.schemas import ChatCompletionMessage, ChatCompletionRequest

MODEL_PREFIX = "vtx-rag:"
MAX_MESSAGE_CHARS = 2000
CHAT_ID_PATTERN = re.compile(r"^[A-Za-z0-9-]{1,128}$")

router = APIRouter(prefix="/v1")


def require_api_key(authorization: str | None = Header(None), settings: Settings = Depends(get_settings)) -> None:
    expected = settings.openai_compat_api_key
    scheme, _, token = (authorization or "").partition(" ")
    if not expected or scheme.lower() != "bearer" or not secrets.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Invalid API key")


@router.get("/models", dependencies=[Depends(require_api_key)])
async def list_models(settings: Settings = Depends(get_settings)) -> dict:
    tenants = await asyncio.to_thread(list_tenants, settings.knowledge_dir, settings.default_tenant)
    return {
        "object": "list",
        "data": [{"id": f"{MODEL_PREFIX}{t}", "object": "model", "created": 0, "owned_by": "vtx"} for t in tenants],
    }


def last_user_text(messages: list[ChatCompletionMessage]) -> str | None:
    content = next((m.content for m in reversed(messages) if m.role == "user"), None)
    if not isinstance(content, list):
        return content
    return " ".join(str(p.get("text", "")) for p in content if p.get("type") == "text")


def _chunk(completion_id: str, created: int, model: str, delta: dict, finish_reason: str | None = None) -> str:
    payload = {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
    }
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


async def _tokens(service: RagAgentService, tenant: str, text: str, thread_id: str | None) -> AsyncGenerator[str, None]:
    async for event in service.stream_chat(tenant, text, thread_id=thread_id):
        if event.event == "token":
            yield str(event.data["content"])


async def _sse(
    model: str, tokens: AsyncGenerator[str, None], completion_id: str, created: int
) -> AsyncGenerator[str, None]:
    yield _chunk(completion_id, created, model, {"role": "assistant"})
    try:
        async for token in tokens:
            yield _chunk(completion_id, created, model, {"content": token})
    except Exception as exc:  # noqa: BLE001 - o stream ja comecou, so resta sinalizar o erro ao cliente
        yield _chunk(completion_id, created, model, {"content": f"\n\n[erro do pipeline: {exc}]"})
    yield _chunk(completion_id, created, model, {}, "stop")
    yield "data: [DONE]\n\n"


@router.post("/chat/completions", dependencies=[Depends(require_api_key)])
async def chat_completions(
    body: ChatCompletionRequest,
    chat_id: str | None = Header(None, alias="X-OpenWebUI-Chat-Id"),
    settings: Settings = Depends(get_settings),
    service: RagAgentService = Depends(get_agent_service),
):
    tenant = body.model.removeprefix(MODEL_PREFIX)
    tenants = await asyncio.to_thread(list_tenants, settings.knowledge_dir, settings.default_tenant)
    if not body.model.startswith(MODEL_PREFIX) or tenant not in tenants:
        raise HTTPException(status_code=404, detail="Unknown model")

    text = (last_user_text(body.messages) or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="No user message found")
    if len(text) > MAX_MESSAGE_CHARS:
        raise HTTPException(status_code=400, detail=f"Message exceeds {MAX_MESSAGE_CHARS} characters")

    # shortcut: sem chat id cada pergunta abre thread nova (sem memoria),
    # exige ENABLE_FORWARD_USER_INFO_HEADERS no Open WebUI
    thread_id = chat_id if chat_id and CHAT_ID_PATTERN.match(chat_id) else None
    completion_id, created = f"chatcmpl-{uuid4().hex}", int(time.time())
    tokens = _tokens(service, tenant, text, thread_id)

    if body.stream:
        return StreamingResponse(_sse(body.model, tokens, completion_id, created), media_type="text/event-stream")

    try:
        answer = "".join([token async for token in tokens]).rstrip()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Pipeline error: {exc}") from exc
    return {
        "id": completion_id,
        "object": "chat.completion",
        "created": created,
        "model": body.model,
        "choices": [{"index": 0, "message": {"role": "assistant", "content": answer}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
    }
