create or replace table gold.daily_kpis as
with o as (
    select
        order_date                                               as day,
        count(*)                                                 as orders,
        count(distinct customer_id)                              as buyers,
        sum(gross_revenue)                                       as gross_revenue,
        sum(net_revenue)                                         as net_revenue,
        sum(case when status = 'cancelled' then 1 else 0 end)    as cancelled_orders,
        sum(case when is_returned then 1 else 0 end)             as returned_orders
    from gold.fct_orders
    group by 1
),
s as (
    select
        cast(session_start as date)                              as day,
        count(*)                                                 as sessions,
        sum(case when reached_cart then 1 else 0 end)            as cart_sessions,
        sum(case when converted then 1 else 0 end)               as converted_sessions
    from gold.sessions
    group by 1
)
select
    coalesce(o.day, s.day)                                               as day,
    coalesce(o.orders, 0)                                                as orders,
    coalesce(o.buyers, 0)                                                as buyers,
    round(coalesce(o.gross_revenue, 0), 2)                               as gross_revenue,
    round(coalesce(o.net_revenue, 0), 2)                                 as net_revenue,
    round(o.net_revenue / nullif(o.orders - o.cancelled_orders, 0), 2)   as aov,
    coalesce(o.cancelled_orders, 0)                                      as cancelled_orders,
    coalesce(o.returned_orders, 0)                                       as returned_orders,
    coalesce(s.sessions, 0)                                              as sessions,
    round(s.converted_sessions / nullif(s.sessions, 0), 4)               as session_conversion_rate,
    round(1 - s.converted_sessions / nullif(s.cart_sessions, 0), 4)      as cart_abandonment_rate,
    round(avg(coalesce(o.net_revenue, 0)) over (order by coalesce(o.day, s.day)
          rows between 6 preceding and current row), 2)                  as net_revenue_7d_avg
from o
full outer join s on o.day = s.day
-- late / spill-over events can create session-only days at the edges; keep the order window
where coalesce(o.day, s.day) between (select min(order_date) from gold.fct_orders)
                                 and (select max(order_date) from gold.fct_orders)
order by 1;
