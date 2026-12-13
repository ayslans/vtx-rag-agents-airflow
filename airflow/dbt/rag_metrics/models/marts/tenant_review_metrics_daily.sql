with reviews as (
    select
        *,
        extract(epoch from (decided_at - review_requested_at)) / 60.0 as review_minutes
    from {{ ref('stg_curation_decisions') }}
    where route = 'human_review'
)

select
    tenant_id,
    coalesce(review_requested_date, decided_date) as metric_date,
    count(*) as reviews_requested,
    count(*) filter (where decision = 'published') as reviews_approved,
    count(*) filter (where decision = 'discarded' and decision_source = 'operator') as reviews_discarded_by_operator,
    count(*) filter (where decision = 'discarded' and decision_source = 'timeout') as reviews_expired,
    avg(review_minutes) as review_minutes_avg,
    percentile_cont(0.9) within group (order by review_minutes) as review_minutes_p90
from reviews
group by 1, 2