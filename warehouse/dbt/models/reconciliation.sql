with applied as (
  select payment_id,sum(allocated_cents) as cents from {{ ref('allocations') }} group by payment_id
)
select p.payment_id as record_id, 'unallocated_payment' as issue from {{ ref('payments') }} p
left join applied a on p.payment_id = a.payment_id where coalesce(a.cents,0) <> p.paid_cents
union all
select a.allocation_id,'invalid_allocation' from {{ ref('allocations') }} a
left join {{ ref('invoices') }} i on i.invoice_id = a.invoice_id
left join {{ ref('payments') }} p on p.payment_id = a.payment_id
where i.invoice_id is null or p.payment_id is null or i.currency <> p.currency
   or a.allocated_cents <= 0 or a.allocated_at < p.received_at or a.allocated_at < i.issued_at
union all
select j.adjustment_id,'unmatched_adjustment' from {{ ref('adjustments') }} j
left join {{ ref('invoices') }} i on i.invoice_id=j.invoice_id where i.invoice_id is null
union all
select j.adjustment_id,'adjustment_before_invoice' from {{ ref('adjustments') }} j
join {{ ref('invoices') }} i on i.invoice_id=j.invoice_id where j.effective_at < i.issued_at
union all
select invoice_id,'invalid_balance' from {{ ref('receivables') }}
where issued_cents < 0 or outstanding_cents < 0
