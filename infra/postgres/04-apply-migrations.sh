#!/bin/sh
# Aplica infra/postgres/migrations/*.sql em ordem lexical. Roda no init (volume vazio, depois dos
# 0[1-3]-*.sql) e por `make db-migrate`. As migrações são idempotentes. O entrypoint faz `source`
# deste arquivo, então o corpo roda em subshell para o `set -eu` não vazar para ele.
# `tr -d '\r'`: um .env com CRLF (Windows) deixaria um \r no fim das senhas.
(
  set -eu
  dbt_pw=$(printf %s "${VTX_DBT_PASSWORD:-}" | tr -d '\r')
  bi_pw=$(printf %s "${VTX_BI_PASSWORD:-}" | tr -d '\r')
  for f in /docker-entrypoint-initdb.d/migrations/*.sql; do
    echo "migracao: $f"
    psql -v ON_ERROR_STOP=1 \
      -v vtx_dbt_password="$dbt_pw" \
      -v vtx_bi_password="$bi_pw" \
      --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f "$f"
  done
)
