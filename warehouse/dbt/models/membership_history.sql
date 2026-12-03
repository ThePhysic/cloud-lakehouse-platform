with revisions as (
    select * from {{ ref('membership_observations') }}
    where event_time <= {{ cutoff() }} and ingested_at <= {{ cutoff() }}
      and valid_from <= {{ cutoff() }}
), ranked as (
    select *,row_number() over (
        partition by membership_id,valid_from order by entity_version desc
    ) as revision from revisions
), intervals as (
    select *,lead(valid_from) over (partition by membership_id order by valid_from) as valid_to
    from ranked where revision=1
)
select event_id as membership_sk,membership_id,member_id,plan_id,location_id,status,
       monthly_price_cents,valid_from,valid_to,entity_version
from intervals where op='upsert'
