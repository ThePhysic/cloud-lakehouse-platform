select l.invoice_id,l.event_id,l.entity_type,l.entity_id,s.entity_version
from {{ ref('finance_lineage') }} l join {{ ref('entity_current') }} s on s.event_id=l.event_id
