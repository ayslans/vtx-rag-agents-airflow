select
    run_id,
    tenant_id,
    document_id,
    route,
    decision,
    decision_source,
    contains_pii,
    confidence,
    agent_error,
    review_requested_at,
    decided_at,
    (decided_at at time zone 'UTC')::date as decided_date,
    (review_requested_at at time zone 'UTC')::date as review_requested_date,
    model
from {{ source('rag', 'curation_decisions') }}