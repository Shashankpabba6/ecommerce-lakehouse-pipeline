-- sessionization: a new session starts after {inactivity_minutes} minutes of inactivity
create or replace table gold.sessions as
with ordered as (
    select
        *,
        lag(event_ts) over (partition by user_id order by event_ts, event_id) as prev_ts
    from silver.events
),
flagged as (
    select
        *,
        case when prev_ts is null
               or event_ts - prev_ts > interval '{inactivity_minutes} minutes'
             then 1 else 0 end as is_new_session
    from ordered
),
numbered as (
    select
        *,
        sum(is_new_session) over (partition by user_id order by event_ts, event_id
                                  rows between unbounded preceding and current row) as session_no
    from flagged
)
select
    user_id || '#' || cast(session_no as varchar)               as session_id,
    user_id,
    not starts_with(user_id, 'anon-')                           as is_known_user,
    min(event_ts)                                               as session_start,
    max(event_ts)                                               as session_end,
    date_diff('second', min(event_ts), max(event_ts))           as duration_seconds,
    count(*)                                                    as events,
    arg_min(page, event_ts)                                     as landing_page,
    max(device)                                                 as device,
    bool_or(event_type = 'add_to_cart')                         as reached_cart,
    bool_or(event_type = 'begin_checkout')                      as reached_checkout,
    bool_or(event_type = 'purchase')                            as converted
from numbered
group by user_id, session_no;
