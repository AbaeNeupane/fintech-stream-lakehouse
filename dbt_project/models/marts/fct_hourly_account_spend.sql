select
    account_id,
    merchant_category,
    event_hour,
    count(event_id)                                                   as total_transactions,
    count(*) filter (where status = 'APPROVED')                       as approved_transactions,
    count(*) filter (where status = 'DECLINED')                       as declined_transactions,
    count(*) filter (where status = 'PENDING')                        as pending_transactions,
    coalesce(sum(amount_usd) filter (where status = 'APPROVED'), 0)   as approved_volume_usd,
    round(
        count(*) filter (where status = 'DECLINED')::numeric / nullif(count(event_id), 0),
        4
    )                                                                 as decline_rate
from {{ ref('stg_payments') }}
group by 1, 2, 3
