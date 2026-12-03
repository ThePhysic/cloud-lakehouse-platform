{{ config(materialized='incremental',incremental_strategy='append',sort=['membership_id','valid_from'],dist='auto') }}
-- Parse each incoming revision once. Retaining both clocks supports a repeatable historical cutoff.
select entity_id as membership_id,event_id,entity_version,op,event_time,ingested_at,batch_no,
       {{ field('member_id') }} as member_id,{{ field('plan_id') }} as plan_id,
       {{ field('location_id') }} as location_id,{{ field('status') }} as status,
       {{ field('monthly_price_cents','bigint') }} as monthly_price_cents,
       coalesce({{ field('effective_at','timestamp') }},event_time) as valid_from
from {{ ref('event_history') }} where entity_type='membership'
{% if is_incremental() %}
  and batch_no > (select coalesce(max(batch_no),0) from {{ this }})
{% endif %}
