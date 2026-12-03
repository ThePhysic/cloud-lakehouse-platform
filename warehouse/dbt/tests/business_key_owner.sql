-- Published facts and dimensions use a domain entity ID as their business key.
select entity_type,entity_id
from {{ ref('known_versions') }}
group by entity_type,entity_id
having count(distinct source_system)>1
