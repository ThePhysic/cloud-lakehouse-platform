with dispatches as (
  select entity_id as shipment_id, event_id as dispatch_event_id, {{ field('carrier_id') }} as carrier_id,
         {{ field('route_id') }} as route_id, {{ field('dispatched_at', 'timestamp') }} as dispatched_at,
         {{ field('promised_at', 'timestamp') }} as promised_at,
         greatest(event_time,ingested_at,{{ field('dispatched_at', 'timestamp') }}) as prediction_at,
         row_number() over (partition by entity_id order by
           greatest(event_time,ingested_at,{{ field('dispatched_at', 'timestamp') }}), entity_version) as observation
  from {{ ref('known_versions') }}
  where entity_type = 'shipment' and op = 'upsert' and {{ field('status') }} = 'dispatched'
)
select f.shipment_id, f.dispatch_event_id, f.carrier_id, f.route_id, f.dispatched_at, f.promised_at,
       f.prediction_at, s.delivered_at,
       greatest(s.outcome_known_at, s.delivered_at) as outcome_known_at,
       case when s.delivered_at > f.promised_at then 1 else 0 end as delayed
from dispatches f join {{ ref('shipments_detail') }} s on s.shipment_id = f.shipment_id
where f.observation = 1 and s.status = 'delivered' and s.delivered_at <= {{ cutoff() }}
  and f.prediction_at < s.delivered_at
