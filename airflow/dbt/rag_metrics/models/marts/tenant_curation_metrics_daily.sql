select
    tenant_id,
    decided_date as metric_date,
    count(*) filter (where route <> 'not_curated') as documents_curated,
    count(*) filter (where route = 'automatic' and decision = 'published') as published_automatic,
    count(*) filter (where route = 'human_review') as sent_to_review,
    count(*) filter (where contains_pii) as with_pii,
    count(*) filter (where agent_error) as agent_errors,
    avg(confidence) as confidence_avg,
    percentile_cont(0.5) within group (order by confidence) as confidence_p50,
    percentile_cont(0.9) within group (order by confidence) as confidence_p90
from {{ ref('stg_curation_decisions') }}
group by 1, 2