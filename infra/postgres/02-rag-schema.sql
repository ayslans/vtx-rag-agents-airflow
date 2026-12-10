-- Extensões
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Role dedicada da API (NOSUPERUSER + NOBYPASSRLS garante enforcement do RLS)
DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'vtx_app') THEN CREATE ROLE vtx_app LOGIN PASSWORD 'vtx_app_secret' NOSUPERUSER NOBYPASSRLS; END IF; END $$;

-- 1. Metadados e deduplicação via SHA-256
CREATE TABLE IF NOT EXISTS documents (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT NOT NULL,
    source_uri TEXT NOT NULL,
    filename TEXT NOT NULL,
    content_hash CHAR(64) NOT NULL,
    status TEXT NOT NULL DEFAULT 'indexed',
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_documents_tenant_hash UNIQUE (tenant_id, content_hash)
);

-- 2. Chunks com vetor denso e tsvector automático
CREATE TABLE IF NOT EXISTS document_chunks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id UUID NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL,
    chunk_index INT NOT NULL,
    content TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    embedding vector(1536) NOT NULL,
    tsv tsvector GENERATED ALWAYS AS (to_tsvector('portuguese', content)) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Índices operacionais, vetorial (HNSW) e lexical/metadados (GIN)
CREATE INDEX IF NOT EXISTS idx_chunks_document_id ON document_chunks (document_id);
CREATE INDEX IF NOT EXISTS idx_chunks_tenant_id ON document_chunks (tenant_id);
CREATE INDEX IF NOT EXISTS idx_chunks_embedding_hnsw
    ON document_chunks USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
CREATE INDEX IF NOT EXISTS idx_chunks_tsv_gin
    ON document_chunks USING gin (tsv);
CREATE INDEX IF NOT EXISTS idx_chunks_metadata_gin
    ON document_chunks USING gin (metadata jsonb_path_ops);

-- 3. Row-Level Security (isolamento por tenant_id)
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE documents FORCE ROW LEVEL SECURITY;

ALTER TABLE document_chunks ENABLE ROW LEVEL SECURITY;
ALTER TABLE document_chunks FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation_documents ON documents
    USING (tenant_id = current_setting('app.current_tenant', true))
    WITH CHECK (tenant_id = current_setting('app.current_tenant', true));

CREATE POLICY tenant_isolation_chunks ON document_chunks
    USING (tenant_id = current_setting('app.current_tenant', true))
    WITH CHECK (tenant_id = current_setting('app.current_tenant', true));

GRANT USAGE ON SCHEMA public TO vtx_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON documents, document_chunks TO vtx_app;

-- 4. Busca Híbrida com Reciprocal Rank Fusion (RRF)
-- Executa como SECURITY INVOKER (padrão), respeitando o RLS da sessão
CREATE OR REPLACE FUNCTION hybrid_search_chunks(
    query_text TEXT,
    query_embedding vector(1536),
    match_count INT DEFAULT 5,
    rrf_k INT DEFAULT 60
)
RETURNS TABLE (
    chunk_id UUID,
    document_id UUID,
    content TEXT,
    metadata JSONB,
    rrf_score DOUBLE PRECISION
)
LANGUAGE sql
STABLE
AS $$ WITH semantic AS ( SELECT id, ROW_NUMBER() OVER (ORDER BY embedding <=> query_embedding) AS rank_ix FROM document_chunks ORDER BY embedding <=> query_embedding LIMIT match_count * 4 ), lexical AS ( SELECT id, ROW_NUMBER() OVER ( ORDER BY ts_rank_cd(tsv, websearch_to_tsquery('portuguese', query_text)) DESC ) AS rank_ix FROM document_chunks WHERE tsv @@ websearch_to_tsquery('portuguese', query_text) ORDER BY ts_rank_cd(tsv, websearch_to_tsquery('portuguese', query_text)) DESC LIMIT match_count * 4 ), fused AS ( SELECT COALESCE(s.id, l.id) AS id, ( COALESCE(1.0 / (rrf_k + s.rank_ix), 0.0) + COALESCE(1.0 / (rrf_k + l.rank_ix), 0.0) )::DOUBLE PRECISION AS score FROM semantic s FULL OUTER JOIN lexical l ON s.id = l.id ) SELECT dc.id AS chunk_id, dc.document_id, dc.content, dc.metadata, f.score AS rrf_score FROM fused f JOIN document_chunks dc ON dc.id = f.id ORDER BY f.score DESC LIMIT match_count; $$;

GRANT EXECUTE ON FUNCTION hybrid_search_chunks(TEXT, vector, INT, INT) TO vtx_app;
