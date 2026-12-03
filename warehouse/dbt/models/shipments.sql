select count(*) as shipment_count,
       count(case when status = 'delivered' and delivered_at <= {{ cutoff() }} then 1 end) as completed,
       count(case when status = 'delivered' and delivered_at <= {{ cutoff() }} and delivered_at <= promised_at then 1 end) as on_time
from {{ ref('shipments_detail') }}
