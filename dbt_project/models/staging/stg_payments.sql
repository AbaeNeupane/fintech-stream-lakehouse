with source as (

    select * from {{ source('silver', 'payments') }}

),

cleaned as (

    select
        event_id,
        account_id,
        upper(trim(merchant_category))           as merchant_category,
        cast(amount as numeric(12, 2))           as amount_usd,
        upper(currency)                          as currency,
        upper(status)                            as status,
        event_timestamp,
        kafka_ingested_at,
        date_trunc('hour', event_timestamp)      as event_hour,
        event_date
    from source
    where amount > 0

)

select * from cleaned
