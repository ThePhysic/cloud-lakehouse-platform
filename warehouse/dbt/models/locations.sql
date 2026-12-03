select location_id,location_name,state_code,daily_capacity
from (
  select *,row_number() over (partition by location_id order by valid_from desc) as recency
  from {{ ref('location_history') }}
) l where recency=1
