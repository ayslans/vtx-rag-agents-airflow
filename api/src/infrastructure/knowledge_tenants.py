import logging
import re
from pathlib import Path

logger = logging.getLogger(__name__)

TENANT_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def list_tenants(knowledge_dir: str, default_tenant: str) -> list[str]:
    root = Path(knowledge_dir)
    if not root.is_dir():
        logger.warning("Pasta de conhecimento ausente: %s", root)
        return [default_tenant]
    dirs = (p.name for p in root.iterdir() if p.is_dir() and not p.name.startswith("."))
    return sorted({n for n in dirs if TENANT_ID_PATTERN.match(n)} | {default_tenant})
