with recent as (
    select vehicle_id, count(*) as observed_days,
           sum(minutes) / 60.0 as operating_hours,
           sum(repairs)::bigint as repairs,
           sum(completed_repairs)::bigint as completed_repairs,
           sum(downtime) as downtime_hours,
           {{ ratio('sum(repair_hours)', 'sum(completed_repairs)') }} as mean_repair_hours,
           {{ ratio('sum(minutes) / 60.0', 'sum(repairs)') }} as hours_per_repair
    from {{ ref('int_vehicle_operations') }}
    where {{ trailing_month('day') }}
    group by vehicle_id
)
select *, dense_rank() over (order by downtime_hours desc, repairs desc) as downtime_rank
from recent
