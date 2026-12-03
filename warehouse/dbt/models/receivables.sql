with adjustments as (
  select invoice_id,sum(adjustment_cents) as cents from {{ ref('adjustments') }} group by invoice_id
), allocations as (
  select invoice_id,sum(allocated_cents) as cents from {{ ref('allocations') }} group by invoice_id
)
select i.invoice_id,i.customer_id,i.currency,i.issued_at,i.due_at,i.issued_cents,
       cast(coalesce(j.cents,0) as bigint) as adjustment_cents,
       cast(coalesce(a.cents,0) as bigint) as allocated_cents,
       cast(i.issued_cents + coalesce(j.cents,0) - coalesce(a.cents,0) as bigint) as outstanding_cents,
       case when cast(i.due_at as date) >= cast('{{ var("as_of") }}' as date) then 'current'
            when cast(i.due_at as date) >= cast('{{ var("as_of") }}' as date) - interval '30 days' then '1-30'
            when cast(i.due_at as date) >= cast('{{ var("as_of") }}' as date) - interval '60 days' then '31-60'
            else '61+' end as age_bucket
from {{ ref('invoices') }} i left join adjustments j on j.invoice_id = i.invoice_id
left join allocations a on a.invoice_id = i.invoice_id
