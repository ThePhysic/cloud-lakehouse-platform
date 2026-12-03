select entity_id as payment_id,event_id,{{ field('amount_cents','bigint') }} as paid_cents,
       {{ field('currency') }} as currency,{{ field('received_at','timestamp') }} as received_at
{{ source_facts('payment') }} and {{ field('received_at','timestamp') }} <= {{ cutoff() }}
