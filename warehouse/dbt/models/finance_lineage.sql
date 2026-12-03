select invoice_id,event_id,'invoice' as entity_type,invoice_id as entity_id from {{ ref('invoices') }}
union all select invoice_id,event_id,'adjustment',adjustment_id from {{ ref('adjustments') }}
union all select invoice_id,event_id,'allocation',allocation_id from {{ ref('allocations') }}
union all select distinct a.invoice_id,p.event_id,'payment',p.payment_id
from {{ ref('allocations') }} a join {{ ref('payments') }} p on p.payment_id=a.payment_id
