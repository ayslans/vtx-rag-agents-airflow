select
    run_id,
    tenant_id,
    document_id,
    status,
    chunk_count,
    created_at,
    (created_at at time zone 'UTC')::date as event_date
from {{ source('rag', 'ingestion_events') }}