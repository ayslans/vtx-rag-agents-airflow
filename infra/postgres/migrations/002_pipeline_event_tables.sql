-- Historico append-only do pipeline. Sem FK para documents: upsert_document recria o documento
-- (novo id) e um CASCADE apagaria o historico das metricas. document_id e referencia logica.
-- Sem grant para vtx_app: so o pipeline (superusuario) e o dbt (BYPASSRLS) acessam.
CREATE TABLE IF NOT EXISTS ingestion_events (
    id           BIGSERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL,
    tenant_id    TEXT NOT NULL,
    source_uri   TEXT NOT NULL,
    content_hash CHAR(64) NOT NULL,
    document_id  UUID,
    status       TEXT NOT NULL CHECK (status IN ('indexed', 'skipped', 'empty')),
    chunk_count  INT NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, tenant_id, source_uri)
);

CREATE TABLE IF NOT EXISTS curation_decisions (
    run_id              TEXT NOT NULL,
    tenant_id           TEXT NOT NULL,
    document_id         UUID NOT NULL,
    route               TEXT NOT NULL CHECK (route IN ('automatic', 'human_review', 'not_curated')),
    decision            TEXT NOT NULL CHECK (decision IN ('published', 'discarded', 'skipped_no_text')),
    decision_source     TEXT NOT NULL CHECK (decision_source IN ('policy', 'operator', 'timeout', 'unknown')),
    contains_pii        BOOLEAN,
    confidence          DOUBLE PRECISION,
    agent_error         BOOLEAN NOT NULL DEFAULT false,
    review_requested_at TIMESTAMPTZ,
    decided_at          TIMESTAMPTZ NOT NULL,
    model               TEXT,
    PRIMARY KEY (run_id, document_id)
);

-- Memoria do agente e global: sem tenant_id, sem RLS.
CREATE TABLE IF NOT EXISTS memory_pruning_runs (
    run_id                       TEXT PRIMARY KEY,
    dry_run                      BOOLEAN NOT NULL,
    expired_threads_checkpoints  INT NOT NULL,
    compacted_checkpoints        INT NOT NULL,
    deleted_writes               INT NOT NULL,
    deleted_blobs                INT NOT NULL,
    total_deleted                INT NOT NULL,
    vacuumed                     BOOLEAN NOT NULL,
    created_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ingestion_events_tenant_created ON ingestion_events (tenant_id, created_at);
CREATE INDEX IF NOT EXISTS idx_curation_decisions_tenant_decided ON curation_decisions (tenant_id, decided_at);

ALTER TABLE ingestion_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion_events FORCE ROW LEVEL SECURITY;
ALTER TABLE curation_decisions ENABLE ROW LEVEL SECURITY;
ALTER TABLE curation_decisions FORCE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE tablename = 'ingestion_events' AND policyname = 'tenant_isolation_ingestion_events') THEN
        CREATE POLICY tenant_isolation_ingestion_events ON ingestion_events
            USING (tenant_id = current_setting('app.current_tenant', true))
            WITH CHECK (tenant_id = current_setting('app.current_tenant', true));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE tablename = 'curation_decisions' AND policyname = 'tenant_isolation_curation_decisions') THEN
        CREATE POLICY tenant_isolation_curation_decisions ON curation_decisions
            USING (tenant_id = current_setting('app.current_tenant', true))
            WITH CHECK (tenant_id = current_setting('app.current_tenant', true));
    END IF;
END
$$;

-- Backfill a partir do estado atual, para as metricas nao comecarem vazias. Descartes anteriores
-- ao upgrade nao deixaram rastro e nao sao recuperaveis. Idempotente: so documentos sem nenhum evento/decisao real recebem backfill
-- (NOT EXISTS), e ON CONFLICT cobre a repeticao do proprio backfill.
INSERT INTO ingestion_events (run_id, tenant_id, source_uri, content_hash, document_id, status, chunk_count, created_at)
SELECT 'backfill', d.tenant_id, d.source_uri, d.content_hash, d.id, 'indexed',
       (SELECT count(*) FROM document_chunks c WHERE c.document_id = d.id AND c.tenant_id = d.tenant_id),
       d.created_at
FROM documents d
WHERE NOT EXISTS (SELECT 1 FROM ingestion_events e WHERE e.document_id = d.id)
ON CONFLICT (run_id, tenant_id, source_uri) DO NOTHING;

INSERT INTO curation_decisions (
    run_id, tenant_id, document_id, route, decision, decision_source,
    contains_pii, confidence, agent_error, review_requested_at, decided_at, model
)
SELECT 'backfill', d.tenant_id, d.id,
       CASE
           WHEN COALESCE((d.metadata->'curation'->'review'->>'contains_pii')::boolean, false)
                OR COALESCE((d.metadata->'curation'->'review'->>'confidence')::double precision, 1) < 0.6
                OR COALESCE(d.metadata->'curation'->'review'->>'notes', '') LIKE '%falha do agente%'
           THEN 'human_review' ELSE 'automatic'
       END,
       'published', 'unknown',
       (d.metadata->'curation'->'review'->>'contains_pii')::boolean,
       (d.metadata->'curation'->'review'->>'confidence')::double precision,
       COALESCE(d.metadata->'curation'->'review'->>'notes', '') LIKE '%falha do agente%',
       NULL, d.updated_at, d.metadata->'curation'->>'model'
FROM documents d
WHERE d.metadata ? 'curation'
  AND NOT EXISTS (SELECT 1 FROM curation_decisions c WHERE c.document_id = d.id)
ON CONFLICT (run_id, document_id) DO NOTHING;
