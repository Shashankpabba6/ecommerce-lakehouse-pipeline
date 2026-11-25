create or replace table gold.dim_product as
select
    product_id,
    product_name,
    category,
    list_price,
    case
        when list_price < 20 then 'budget'
        when list_price < 80 then 'mid'
        else 'premium'
    end as price_band
from silver.products;
