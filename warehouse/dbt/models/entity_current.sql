select * from (
    select v.*, row_number() over (
        partition by source_system, entity_type, entity_id order by entity_version desc
    ) as version_rank
    from {{ ref('known_versions') }} v
) ranked where version_rank = 1 and op = 'upsert'
