-- type 1: latest snapshot wins
create or replace temp table stg_products as
select * exclude (rn)
from (
    select
        trim(product_id)                     as product_id,
        trim(product_name)                   as product_name,
        lower(trim(category))                as category,
        cast(list_price as decimal(12, 2))   as list_price,
        cast(batch_date as date)             as batch_date,
        row_number() over (partition by trim(product_id) order by batch_date desc) as rn
    from read_parquet('{bronze}/products/*/*.parquet', hive_partitioning = true, hive_types_autocast = false)
    where batch_date in ({batches})
)
where rn = 1;

delete from silver.products t using stg_products s where t.product_id = s.product_id;
insert into silver.products select * from stg_products;
