-- Sem metadata nem texto: so contagens. Pedacos via count(*), nunca content.
select
    d.id as document_id,
    d.tenant_id,
    d.status,
    d.created_at,
    (d.created_at at time zone 'UTC')::date as created_date,
    (
        select count(*)
        from {{ source('rag', 'document_chunks') }} c
        where c.document_id = d.id and c.tenant_id = d.tenant_id
    ) as chunk_count
from {{ source('rag', 'documents') }} d