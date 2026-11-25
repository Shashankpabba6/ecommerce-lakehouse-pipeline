-- SCD2 for one snapshot batch. Called once per batch, in date order.
create or replace temp table stg_customers as
select customer_id, email, country, segment, signup_date,
       cast(batch_date as date) as batch_date,
       md5(concat_ws('|', coalesce(email, ''), coalesce(country, ''), coalesce(segment, ''))) as attr_hash
from (
    select
        trim(customer_id)                     as customer_id,
        nullif(lower(trim(email)), '')        as email,
        nullif(upper(trim(country)), '')      as country,
        nullif(lower(trim(segment)), '')      as segment,
        try_cast(signup_date as date)         as signup_date,
        batch_date,
        row_number() over (partition by trim(customer_id) order by _ingested_at desc) as rn
    from read_parquet('{bronze}/customers/*/*.parquet', hive_partitioning = true, hive_types_autocast = false)
    where batch_date = '{batch}'
)
where rn = 1;

-- close versions whose attributes changed
update silver.customers t
set valid_to = s.batch_date,
    is_current = false
from stg_customers s
where t.customer_id = s.customer_id
  and t.is_current
  and t.attr_hash <> s.attr_hash;

-- open a new version for changed + brand new customers
insert into silver.customers
select
    s.customer_id, s.email, s.country, s.segment, s.signup_date, s.attr_hash,
    case when seen.customer_id is null
         then least(coalesce(s.signup_date, s.batch_date), s.batch_date)
         else s.batch_date end              as valid_from,
    date '9999-12-31'                       as valid_to,
    true                                    as is_current
from stg_customers s
left join (select distinct customer_id from silver.customers) seen using (customer_id)
where not exists (
    select 1 from silver.customers t where t.customer_id = s.customer_id and t.is_current
);
