with movement as (
    select month_end,opening_location as location_id,was_active as opening_active,
           case when was_active=1 and is_active=1 then 1 else 0 end as retained,
           case when was_active=1 and is_active=0 then 1 else 0 end as cancellations,
           0 as new_memberships,0 as active_memberships,cast(0 as bigint) as mrr_cents
    from {{ ref('membership_periods') }} where opening_location is not null
    union all
    select month_end,closing_location,0,0,0,joined_in_period,is_active,recurring_cents
    from {{ ref('membership_periods') }} where closing_location is not null
)
select month_end,location_id,sum(opening_active) as opening_active,sum(retained) as retained,
       sum(cancellations) as cancellations,sum(new_memberships) as new_memberships,
       sum(active_memberships) as active_memberships,sum(mrr_cents) as mrr_cents
from movement group by month_end,location_id
