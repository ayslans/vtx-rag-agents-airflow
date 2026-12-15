import asyncio
import secrets

from fastapi import APIRouter, Depends, Header, HTTPException

from infrastructure.config import Settings
from infrastructure.knowledge_tenants import list_tenants
from interfaces.http.deps import get_settings

MODEL_PREFIX = "vtx-rag:"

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
