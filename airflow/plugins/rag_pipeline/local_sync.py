import os
from pathlib import Path
from typing import Any

LOCAL_SUPPORTED_EXTENSIONS = (".pdf", ".md", ".txt", ".csv", ".json")


def check_knowledge_dir(root_dir: str) -> str | None:
    path = Path(root_dir)
    if not path.exists():
        return f"Pasta de aprendizado {root_dir} nao existe"
    if not path.is_dir():
        return f"Pasta de aprendizado {root_dir} nao e um diretorio"
    if not os.access(path, os.R_OK | os.X_OK):
        return f"Pasta de aprendizado {root_dir} sem permissao de leitura"
    return None


def plan_reconciliation(
    docs: list[dict[str, Any]], tenant_filter: str, known_tenants: list[str]
) -> dict[str, list[str]]:
    # Sem arquivos escaneados nada e apagado: caminho de host errado vira diretorio vazio.
    if not docs:
        return {}
    plan: dict[str, list[str]] = {}
    for doc in docs:
        plan.setdefault(doc["tenant_id"], []).append(doc["source_uri"])
    for tenant in known_tenants if tenant_filter == "all" else [tenant_filter]:
        plan.setdefault(tenant, [])
    return plan


def discover_local_knowledge(
    root_dir: str,
    default_tenant: str = "local",
    tenant_filter: str = "all",
) -> list[dict[str, Any]]:
    base = Path(root_dir)
    if not base.exists() or not base.is_dir():
        return []

    docs: list[dict[str, Any]] = []
    for path in sorted(base.rglob("*")):
        if not path.is_file() or path.name.startswith("."):
            continue
        if path.suffix.lower() not in LOCAL_SUPPORTED_EXTENSIONS:
            continue

        rel = path.relative_to(base)
        tenant_id = rel.parts[0] if len(rel.parts) > 1 else default_tenant
        if tenant_filter != "all" and tenant_id != tenant_filter:
            continue

        rel_posix = rel.as_posix()
        docs.append(
            {
                "tenant_id": tenant_id,
                "path": str(path),
                "filename": path.name,
                "relative_path": rel_posix,
                "source_uri": f"file://conhecimento/{rel_posix}",
            }
        )
    return docs
