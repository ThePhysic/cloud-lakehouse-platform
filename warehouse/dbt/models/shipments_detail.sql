select entity_id as shipment_id, event_id,
       {{ field('customer_id') }} as customer_id, {{ field('carrier_id') }} as carrier_id,
       {{ field('route_id') }} as route_id, {{ field('status') }} as status,
       {{ field('dispatched_at', 'timestamp') }} as dispatched_at,
       {{ field('promised_at', 'timestamp') }} as promised_at,
       {{ field('delivered_at', 'timestamp') }} as delivered_at,
       {{ field('cost_cents', 'bigint') }} as cost_cents,greatest(event_time,ingested_at) as outcome_known_at
{{ source_facts('shipment') }} and {{ field('dispatched_at', 'timestamp') }} <= {{ cutoff() }}
