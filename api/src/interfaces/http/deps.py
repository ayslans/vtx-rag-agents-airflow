from fastapi import Header, HTTPException, Request

from application.agent_service import RagAgentService
from infrastructure.config import Settings


def require_tenant(x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID")) -> str:
    tenant = (x_tenant_id or "").strip()
    if not tenant:
        raise HTTPException(status_code=400, detail="Header 'X-Tenant-ID' is required.")
    return tenant


def get_agent_service(request: Request) -> RagAgentService:
    return request.app.state.agent_service


def get_settings(request: Request) -> Settings:
    return request.app.state.settings
