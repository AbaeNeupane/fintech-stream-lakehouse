select
    event_date,
    merchant_category,
    count(event_id)                                                   as total_transactions,
    count(*) filter (where status = 'APPROVED')                       as approved_transactions,
    coalesce(sum(amount_usd) filter (where status = 'APPROVED'), 0)   as approved_volume_usd,
    round(avg(amount_usd) filter (where status = 'APPROVED'), 2)      as avg_approved_ticket_usd,
    round(
        count(*) filter (where status = 'DECLINED')::numeric / nullif(count(event_id), 0),
        4
    )                                                                 as decline_rate
from {{ ref('stg_payments') }}
group by 1, 2
