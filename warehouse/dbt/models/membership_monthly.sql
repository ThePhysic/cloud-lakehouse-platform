with movement as (
    select month_end,opening_location as location_id,was_active as opening_active,
           case when was_active=1 and is_active=1 then 1 else 0 end as retained,
           case when was_active=1 and is_active=0 then 1 else 0 end as cancellations,
           0 as new_memberships,0 as active_memberships,cast(0 as bigint) as mrr_cents
    from {{ ref('membership_periods') }} where opening_location is not null
    union all
    select month_end,closing_location,0,0,0,0,is_active,recurring_cents
    from {{ ref('membership_periods') }} where closing_location is not null
    union all
    select month_end,first_location,0,0,0,1,0,0
    from {{ ref('membership_periods') }} where joined_in_period=1
), sites as (
    select location_id,min(valid_from) as opened_at from {{ ref('location_history') }} group by location_id
), periods as (
    select distinct month_end from {{ ref('membership_periods') }}
)
select p.month_end,s.location_id,coalesce(sum(m.opening_active),0) as opening_active,
       coalesce(sum(m.retained),0) as retained,coalesce(sum(m.cancellations),0) as cancellations,
       coalesce(sum(m.new_memberships),0) as new_memberships,
       coalesce(sum(m.active_memberships),0) as active_memberships,coalesce(sum(m.mrr_cents),0) as mrr_cents
from periods p join sites s on s.opened_at < cast(p.month_end as timestamp) + interval '1 day'
left join movement m on m.month_end=p.month_end and m.location_id=s.location_id
group by p.month_end,s.location_id
