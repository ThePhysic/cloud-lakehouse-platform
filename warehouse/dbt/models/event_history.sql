{{ config(materialized='incremental', incremental_strategy='append', sort=['entity_type','entity_id','entity_version'], dist='auto') }}
-- Landing admits an event_id and entity version at most once per source.
-- Select by durable arrival sequence so late business times cannot be skipped.
select event_id, event_type, source_system, schema_version, entity_type, entity_id,
       entity_version, event_time, ingested_at, correlation_id, op, payload_json, batch_no
from {{ source('p7_landing', 'events') }}
{% if is_incremental() %}
where batch_no > (select coalesce(max(batch_no), 0) from {{ this }})
{% endif %}
