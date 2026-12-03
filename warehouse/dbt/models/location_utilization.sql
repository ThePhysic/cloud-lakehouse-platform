with counts as (
  select cast(visited_at as date) as visit_day,location_id,count(*) as visits from {{ ref('visits') }}
  group by cast(visited_at as date),location_id
), operating_days as (
  select d.day,l.location_id,l.daily_capacity,
         row_number() over (partition by d.day,l.location_id order by l.valid_from desc) as recency
  from {{ source('p7_landing','calendar') }} d join {{ ref('location_history') }} l
  on l.valid_from < cast(d.day as timestamp) + interval '1 day'
  and (l.valid_to is null or l.valid_to > cast(d.day as timestamp))
)
select d.day as visit_day,d.location_id,coalesce(c.visits,0) as visits,d.daily_capacity
from operating_days d left join counts c on c.visit_day=d.day and c.location_id=d.location_id
where d.recency=1
