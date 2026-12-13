-- Renomeia a chave de metadata gravada pela DAG de enriquecimento. Idempotente: depois da primeira
-- execução nenhuma linha tem a chave 'enrichment', então o UPDATE não casa com nada.
UPDATE documents
SET metadata = (metadata - 'enrichment') || jsonb_build_object('curation', metadata->'enrichment')
WHERE metadata ? 'enrichment';
