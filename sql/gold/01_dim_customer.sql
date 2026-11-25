create or replace table gold.dim_customer as
select
    substr(md5(customer_id || '|' || cast(valid_from as varchar)), 1, 16) as customer_sk,
    customer_id,
    email,
    country,
    segment,
    signup_date,
    valid_from,
    valid_to,
    is_current
from silver.customers;
