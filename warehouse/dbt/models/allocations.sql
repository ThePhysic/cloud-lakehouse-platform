select entity_id as allocation_id,event_id,{{ field('invoice_id') }} as invoice_id,
       {{ field('payment_id') }} as payment_id,{{ field('amount_cents','bigint') }} as allocated_cents,
       {{ field('allocated_at','timestamp') }} as allocated_at
{{ source_facts('allocation') }} and {{ field('allocated_at','timestamp') }} <= {{ cutoff() }}
