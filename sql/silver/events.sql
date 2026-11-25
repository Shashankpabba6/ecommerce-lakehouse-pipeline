-- {device_expr} is filled in by the loader: the `device` field only exists in
-- batches after the tracker upgrade (schema drift), so older reads get null.
create or replace temp table stg_events as
select * exclude (rn)
from (
    select
        trim(event_id)                         as event_id,
        trim(user_id)                          as user_id,
        lower(trim(event_type))                as event_type,
        cast(event_ts as timestamp)            as event_ts,
        cast(cast(event_ts as timestamp) as date) as event_date,
        page,
        nullif(product_id, '')                 as product_id,
        {device_expr}                          as device,
        cast(batch_date as date)               as batch_date,
        cast(cast(event_ts as timestamp) as date) < cast(batch_date as date) as is_late,
        row_number() over (partition by trim(event_id) order by _ingested_at) as rn
    from read_parquet('{bronze}/events/*/*.parquet', hive_partitioning = true,
                      hive_types_autocast = false, union_by_name = true)
    where batch_date in ({batches})
)
where rn = 1;

-- tracker retries can re-send an event in a later batch; first one wins
insert into silver.events
select s.* from stg_events s
where not exists (select 1 from silver.events t where t.event_id = s.event_id);
