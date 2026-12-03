select v.visit_id as record_id from {{ ref('visits') }} v left join {{ ref('location_history') }} l
on l.location_id=v.location_id and v.visited_at >= l.valid_from
and (l.valid_to is null or v.visited_at < l.valid_to) where l.location_id is null
union all
select location_id from {{ ref('location_history') }} where daily_capacity < 0
union all
select h.membership_sk from {{ ref('membership_history') }} h left join {{ ref('locations') }} l
on h.location_id=l.location_id where l.location_id is null
union all
select h.membership_sk from {{ ref('membership_history') }} h left join {{ ref('entity_current') }} p
on p.entity_type='plan' and p.entity_id=h.plan_id where p.entity_id is null
union all
select h.membership_sk from {{ ref('membership_history') }} h left join {{ ref('entity_current') }} m
on m.entity_type='member' and m.entity_id=h.member_id where m.entity_id is null
