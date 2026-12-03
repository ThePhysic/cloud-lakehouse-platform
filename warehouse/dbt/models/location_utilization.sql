with counts as (
  select cast(visited_at as date) as visit_day,location_id,count(*) as visits from {{ ref('visits') }}
  group by cast(visited_at as date),location_id
)
select d.day as visit_day,l.location_id,coalesce(c.visits,0) as visits,l.daily_capacity
from {{ source('p7_landing','calendar') }} d cross join {{ ref('locations') }} l
left join counts c on c.visit_day=d.day and c.location_id=l.location_id
where d.day between (select cast(min(valid_from) as date) from {{ ref('membership_history') }})
and cast('{{ var("as_of") }}' as date)
