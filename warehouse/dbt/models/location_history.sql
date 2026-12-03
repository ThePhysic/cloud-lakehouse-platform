with revisions as (
  select entity_id as location_id,event_time as valid_from,entity_version,op,
         {{ field('name') }} as location_name,{{ field('state_code') }} as state_code,
         {{ field('daily_capacity','bigint') }} as daily_capacity,
         row_number() over (partition by entity_id,event_time order by entity_version desc) as revision
  from {{ ref('known_versions') }} where entity_type='location'
), intervals as (
  select *,lead(valid_from) over (partition by location_id order by valid_from) as valid_to
  from revisions where revision=1
)
select location_id,location_name,state_code,daily_capacity,valid_from,valid_to
from intervals where op='upsert'
