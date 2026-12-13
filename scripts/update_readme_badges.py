"""Sincroniza as versões das flags do README com as versões fixadas no projeto.

Uso: python scripts/update_readme_badges.py
Reescreve o README só se alguma versão mudou; falha se uma fonte ou flag não for encontrada.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
README = ROOT / "README.md"

# (rótulo da flag no shields.io, cor da flag, arquivo-fonte, regex com um grupo de versão, formato do valor)
BADGES = [
    ("Python", "3776AB", "airflow/Dockerfile", r"apache/airflow:[\d.]+-python([\d.]+)", "{}+"),
    ("Apache Airflow", "017CEE", "airflow/Dockerfile", r"apache/airflow:([\d.]+)-python", "{}"),
    ("Astronomer Cosmos", "6B4FBB", "airflow/requirements.txt", r"^astronomer-cosmos==(\S+)", "{}"),
    ("dbt-core", "FF694B", "airflow/Dockerfile", r"dbt-core==(\S+)", "{}"),
    ("PyMuPDF", "00A3E0", "airflow/requirements.txt", r"^pymupdf==(\S+)", "{}"),
    ("PostgreSQL", "4169E1", "docker-compose.yml", r"pgvector/pgvector:pg(\d+)", "{}"),
    ("pgAdmin 4", "336791", "docker-compose.yml", r"dpage/pgadmin4:(\S+)", "{}"),
    ("Ruff", "D7FF64", ".github/workflows/ci.yml", r"ruff==(\S+)", "{}"),
    ("Jenkins", "D24939", "infra/jenkins/Dockerfile", r"jenkins/jenkins:([\d.]+)-lts", "{}"),
]


def shields_escape(text: str) -> str:
    # shields.io: "-" vira "--", "_" vira "__", espaço vira %20, "+" vira %2B.
    return text.replace("-", "--").replace("_", "__").replace(" ", "%20").replace("+", "%2B")


def read_version(source: str, pattern: str) -> str:
    match = re.search(pattern, (ROOT / source).read_text(encoding="utf-8"), re.MULTILINE)
    if not match:
        raise SystemExit(f"versão não encontrada em {source} com {pattern!r}")
    return match.group(1)


def sync(readme: str) -> str:
    for label, color, source, pattern, fmt in BADGES:
        version = fmt.format(read_version(source, pattern))
        if label == "PostgreSQL":
            # A flag do Postgres mostra a versão no rótulo: "PostgreSQL 16-pgvector + RLS".
            badge = rf"(badge/PostgreSQL%20)\d+(-[^-]+-{color})"
            readme, count = re.subn(badge, rf"\g<1>{version}\g<2>", readme)
        else:
            badge = rf"(badge/{re.escape(shields_escape(label))}-).+?(-{color})"
            readme, count = re.subn(badge, rf"\g<1>{shields_escape(version)}\g<2>", readme)
        if count != 1:
            raise SystemExit(f"flag {label!r} encontrada {count} vez(es) no README; esperado 1")
    return readme


def main() -> int:
    current = README.read_bytes().decode("utf-8")  # bytes: preserva os fins de linha do arquivo
    updated = sync(current)
    if updated == current:
        print("flags do README já estão em dia")
        return 0
    README.write_bytes(updated.encode("utf-8"))
    print("flags do README atualizadas")
    return 0


if __name__ == "__main__":
    sys.exit(main())
