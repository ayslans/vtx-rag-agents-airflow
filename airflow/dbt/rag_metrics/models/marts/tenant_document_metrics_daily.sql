with events as (
    select
        tenant_id,
        event_date as metric_date,
        count(*) filter (where status = 'indexed') as documents_indexed,
        count(*) filter (where status = 'skipped') as duplicates_skipped,
        count(*) filter (where status = 'empty') as empty_files,
        coalesce(sum(chunk_count) filter (where status = 'indexed'), 0) as chunks_created
    from {{ ref('stg_ingestion_events') }}
    group by 1, 2
),

stock as (
    select
        tenant_id,
        created_date as metric_date,
        count(*) as documents_added,
        sum(chunk_count) as chunks_added
    from {{ ref('stg_documents') }}
    group by 1, 2
),

joined as (
    select
        coalesce(e.tenant_id, s.tenant_id) as tenant_id,
        coalesce(e.metric_date, s.metric_date) as metric_date,
        coalesce(e.documents_indexed, 0) as documents_indexed,
        coalesce(e.duplicates_skipped, 0) as duplicates_skipped,
        coalesce(e.empty_files, 0) as empty_files,
        coalesce(e.chunks_created, 0) as chunks_created,
        coalesce(s.documents_added, 0) as documents_added,
        coalesce(s.chunks_added, 0) as chunks_added
    from events e
    full outer join stock s on s.tenant_id = e.tenant_id and s.metric_date = e.metric_date
)

select
    tenant_id,
    metric_date,
    documents_indexed,
    duplicates_skipped,
    empty_files,
    chunks_created,
    sum(documents_added) over w as documents_total,
    sum(chunks_added) over w as chunks_total
from joined
window w as (partition by tenant_id order by metric_date rows between unbounded preceding and current row)