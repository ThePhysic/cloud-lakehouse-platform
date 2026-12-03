select entity_id as invoice_id,event_id,{{ field('shipment_id') }} as shipment_id,
       {{ field('customer_id') }} as customer_id,{{ field('currency') }} as currency,
       {{ field('amount_cents','bigint') }} as issued_cents,
       {{ field('issued_at','timestamp') }} as issued_at,{{ field('due_at','timestamp') }} as due_at
{{ source_facts('invoice') }} and {{ field('issued_at','timestamp') }} <= {{ cutoff() }}
