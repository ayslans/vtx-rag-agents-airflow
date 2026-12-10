CREATE SCHEMA IF NOT EXISTS agent_memory AUTHORIZATION vtx_app;
GRANT USAGE, CREATE ON SCHEMA agent_memory TO vtx_app;

CREATE OR REPLACE FUNCTION agent_memory.extract_checkpoint_ts(cp JSONB)
RETURNS TIMESTAMPTZ
LANGUAGE sql
IMMUTABLE
STRICT
PARALLEL SAFE
AS $$ SELECT (cp->>'ts')::timestamptz; $$;

ALTER FUNCTION agent_memory.extract_checkpoint_ts(JSONB) OWNER TO vtx_app;
GRANT EXECUTE ON FUNCTION agent_memory.extract_checkpoint_ts(JSONB) TO vtx_app;
