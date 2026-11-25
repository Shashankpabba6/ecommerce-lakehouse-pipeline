create or replace table gold.customer_ltv as
with per_customer as (
    select
        customer_id,
        min(order_date)                                  as first_order_date,
        max(order_date)                                  as last_order_date,
        count(*) filter (where status not in ('cancelled')) as orders,
        sum(net_revenue)                                 as lifetime_net_revenue
    from gold.fct_orders
    group by 1
),
ref as (select max(order_date) as as_of from gold.fct_orders)
select
    p.customer_id,
    c.country,
    c.segment,
    p.first_order_date,
    p.last_order_date,
    p.orders,
    round(p.lifetime_net_revenue, 2)                                 as lifetime_net_revenue,
    date_diff('day', p.last_order_date, ref.as_of)                   as recency_days,
    ntile(4) over (order by p.lifetime_net_revenue)                  as value_quartile
from per_customer p
cross join ref
left join gold.dim_customer c on c.customer_id = p.customer_id and c.is_current;
