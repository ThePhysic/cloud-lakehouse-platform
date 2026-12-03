select i.invoice_id from {{ ref('invoices') }} i
left join {{ ref('shipments_detail') }} s on s.shipment_id=i.shipment_id
where s.shipment_id is null or s.customer_id <> i.customer_id
union all
select shipment_id from {{ ref('shipments_detail') }}
where status='delivered' and (delivered_at is null or delivered_at < dispatched_at)
