with v as (
  select entity_id as visit_id,event_id,{{ field('membership_id') }} as membership_id,
         {{ field('location_id') }} as location_id,{{ field('visited_at','timestamp') }} as visited_at
  {{ source_facts('visit') }} and {{ field('visited_at','timestamp') }} <= {{ cutoff() }}
)
select v.*,h.membership_sk,h.plan_id from v left join {{ ref('membership_history') }} h
on h.membership_id=v.membership_id and v.visited_at >= h.valid_from
and (h.valid_to is null or v.visited_at < h.valid_to)
