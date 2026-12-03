with dates as (
    select day as month_end,cast(date_trunc('month',day) as timestamp) as opening,
           cast(day as timestamp) + interval '1 day' as closing
    from {{ source('p7_landing','calendar') }} where (is_month_end or day=cast('{{ var("as_of") }}' as date))
      and day between (select cast(min(valid_from) as date) from {{ ref('membership_history') }})
      and cast('{{ var("as_of") }}' as date)
), members as (
    select membership_id,valid_from as joined_at,location_id as first_location,
           row_number() over (partition by membership_id order by valid_from) as observation
    from {{ ref('membership_history') }}
)
select d.month_end,m.membership_id,cast(date_trunc('month',m.joined_at) as date) as cohort_month,
       m.first_location,h0.location_id as opening_location,h1.location_id as closing_location,
       case when h0.status='active' then 1 else 0 end as was_active,
       case when h1.status='active' then 1 else 0 end as is_active,
       case when m.joined_at >= d.opening then 1 else 0 end as joined_in_period,
       case when h1.status='active' then h1.monthly_price_cents else 0 end as recurring_cents
from dates d join members m on m.observation=1 and m.joined_at < d.closing
left join {{ ref('membership_history') }} h0 on h0.membership_id=m.membership_id
and h0.valid_from < d.opening and (h0.valid_to >= d.opening or h0.valid_to is null)
left join {{ ref('membership_history') }} h1 on h1.membership_id=m.membership_id
and h1.valid_from < d.closing and (h1.valid_to >= d.closing or h1.valid_to is null)
