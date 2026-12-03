with b as (
  select entity_id as billing_id,event_id,{{ field('membership_id') }} as membership_id,
         {{ field('currency') }} as currency,{{ field('kind') }} as kind,
         {{ field('amount_cents','bigint') }} as amount_cents,{{ field('billed_at','timestamp') }} as billed_at
  {{ source_facts('billing') }} and {{ field('billed_at','timestamp') }} <= {{ cutoff() }}
)
select b.*,h.membership_sk,h.plan_id,h.location_id from b left join {{ ref('membership_history') }} h
on h.membership_id=b.membership_id and b.billed_at >= h.valid_from and (h.valid_to is null or b.billed_at < h.valid_to)
