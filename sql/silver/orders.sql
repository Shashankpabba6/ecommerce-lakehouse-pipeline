-- Incremental upsert of orders from the new bronze batches.
-- An order is re-exported every time its status changes, so we keep the latest
-- version by updated_at and never let an older export overwrite a newer one.
create or replace temp table stg_orders as
with src as (
    select *
    from read_parquet('{bronze}/orders/*/*.parquet', hive_partitioning = true, hive_types_autocast = false)
    where batch_date in ({batches})
),
typed as (
    select
        trim(order_id)                                              as order_id,
        trim(customer_id)                                           as customer_id,
        try_cast(order_ts as timestamp)                             as order_ts,
        try_cast(updated_at as timestamp)                           as updated_at,
        lower(trim(status))                                         as status,
        upper(coalesce(nullif(trim(currency), ''), 'USD'))          as currency,
        try_cast(replace(trim(shipping_amount), '$', '') as decimal(10, 2)) as shipping_amount,
        nullif(trim(coupon_code), '')                               as coupon_code,
        cast(batch_date as date)                                    as batch_date,
        _ingested_at
    from src
    where nullif(trim(order_id), '') is not null
)
select * exclude (rn)
from (
    select *, row_number() over (partition by order_id order by updated_at desc, _ingested_at desc) as rn
    from typed
    where order_ts is not null and updated_at is not null
)
where rn = 1;

delete from silver.orders t
using stg_orders s
where t.order_id = s.order_id
  and s.updated_at >= t.updated_at;

insert into silver.orders
select s.*
from stg_orders s
where not exists (select 1 from silver.orders t where t.order_id = s.order_id);
