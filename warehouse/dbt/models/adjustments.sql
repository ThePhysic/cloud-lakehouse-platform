select entity_id as adjustment_id,event_id,{{ field('invoice_id') }} as invoice_id,
       {{ field('amount_cents','bigint') }} as adjustment_cents,{{ field('effective_at','timestamp') }} as effective_at
{{ source_facts('adjustment') }} and {{ field('effective_at','timestamp') }} <= {{ cutoff() }}
