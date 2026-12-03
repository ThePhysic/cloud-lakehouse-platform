select month_end,cohort_month,count(*) as cohort_members,sum(is_active) as active_members
from {{ ref('membership_periods') }} group by month_end,cohort_month
