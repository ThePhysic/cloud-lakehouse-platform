select visit_id as record_id from {{ ref('visits') }} where membership_sk is null
union all select billing_id from {{ ref('billing') }} where membership_sk is null
union all select membership_id from {{ ref('membership_history') }} where valid_to <= valid_from
