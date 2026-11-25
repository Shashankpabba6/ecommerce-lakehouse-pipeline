create or replace temp table stg_order_items as
select * exclude (rn)
from (
    select
        trim(order_id)                          as order_id,
        cast(line_no as integer)                as line_no,
        trim(product_id)                        as product_id,
        cast(quantity as integer)               as quantity,
        cast(unit_price as decimal(12, 2))      as unit_price,
        coalesce(try_cast(discount as decimal(4, 2)), 0) as discount,
        cast(batch_date as date)                as batch_date,
        row_number() over (partition by trim(order_id), line_no order by _ingested_at desc) as rn
    from read_parquet('{bronze}/order_items/*/*.parquet', hive_partitioning = true, hive_types_autocast = false)
    where batch_date in ({batches})
)
where rn = 1;

delete from silver.order_items t
using stg_order_items s
where t.order_id = s.order_id and t.line_no = s.line_no;

insert into silver.order_items select * from stg_order_items;
