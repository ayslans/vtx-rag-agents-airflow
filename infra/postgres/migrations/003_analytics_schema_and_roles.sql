-- Schema analytics (escrito pelo dbt) e roles de metricas. Idempotente; as senhas vem das variaveis
-- psql vtx_dbt_password / vtx_bi_password (04-apply-migrations.sh) e sao reaplicadas a cada execucao,
-- o que permite rotacao via `make db-migrate`.
\if :{?vtx_dbt_password}
\else
  \set vtx_dbt_password ''
\endif
\if :{?vtx_bi_password}
\else
  \set vtx_bi_password ''
\endif

SELECT (length(:'vtx_dbt_password') = 0 OR length(:'vtx_bi_password') = 0) AS senha_vazia \gset
\if :senha_vazia
  DO $$ BEGIN RAISE EXCEPTION 'VTX_DBT_PASSWORD e VTX_BI_PASSWORD sao obrigatorias; rode make env (ou adicione ao .env)'; END $$;
\endif

SELECT 'CREATE ROLE vtx_dbt LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'vtx_dbt') \gexec
SELECT 'CREATE ROLE vtx_bi LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'vtx_bi') \gexec

-- dbt le tudo (BYPASSRLS) e escreve so em analytics; BI nunca ignora RLS.
ALTER ROLE vtx_dbt WITH LOGIN BYPASSRLS PASSWORD :'vtx_dbt_password';
ALTER ROLE vtx_bi WITH LOGIN NOBYPASSRLS PASSWORD :'vtx_bi_password';

CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION vtx_dbt;

GRANT SELECT ON documents, document_chunks, ingestion_events, curation_decisions, memory_pruning_runs TO vtx_dbt;

GRANT USAGE ON SCHEMA analytics TO vtx_bi;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO vtx_bi;
ALTER DEFAULT PRIVILEGES FOR ROLE vtx_dbt IN SCHEMA analytics GRANT SELECT ON TABLES TO vtx_bi;
-- public mantem os defaults (vtx_app depende deles); vtx_bi nao recebe nenhum SELECT la.
