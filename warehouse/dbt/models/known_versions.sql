select * from {{ ref('event_history') }}
where ingested_at <= {{ cutoff() }} and event_time <= {{ cutoff() }}
