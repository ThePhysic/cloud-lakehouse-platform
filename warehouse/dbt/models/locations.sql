select entity_id as location_id,{{ field('name') }} as location_name,
       {{ field('state_code') }} as state_code,{{ field('daily_capacity','integer') }} as daily_capacity
{{ source_facts('location') }}
