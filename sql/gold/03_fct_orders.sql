-- grain: one row per order. customer attributes are joined as of the order date
-- (point-in-time correct thanks to SCD2), so a customer who moved from IN to US
-- keeps their old orders attributed to IN.
create or replace table gold.fct_orders as
with lines as (
    select
        order_id,
        count(*)                                           as line_count,
        sum(quantity)                                      as units,
        sum(quantity * unit_price)                         as gross_revenue,
        sum(quantity * unit_price * discount)              as discount_amount
    from silver.order_items
    group by 1
)
select
    o.order_id,
    cast(o.order_ts as date)                               as order_date,
    o.order_ts,
    o.customer_id,
    c.customer_sk,
    c.country                                              as customer_country,
    c.segment                                              as customer_segment,
    o.status,
    o.coupon_code,
    coalesce(l.line_count, 0)                              as line_count,
    coalesce(l.units, 0)                                   as units,
    round(coalesce(l.gross_revenue, 0), 2)                 as gross_revenue,
    round(coalesce(l.discount_amount, 0), 2)               as discount_amount,
    coalesce(o.shipping_amount, 0)                         as shipping_amount,
    case
        when o.status in ('cancelled', 'returned') then 0
        else round(coalesce(l.gross_revenue, 0) - coalesce(l.discount_amount, 0) + coalesce(o.shipping_amount, 0), 2)
    end                                                    as net_revenue,
    o.status = 'returned'                                  as is_returned,
    o.updated_at
from silver.orders o
left join lines l using (order_id)
left join gold.dim_customer c
       on c.customer_id = o.customer_id
      and cast(o.order_ts as date) >= c.valid_from
      and cast(o.order_ts as date) <  c.valid_to;
