-- Calendar ranges skip gaps. Corrections to the incremental input propagate to every affected day.
with rolling as (
    select day, fleet_group, group_day_key,
           count(*) over period as observed_days,
           sum(vehicles) over period as vehicle_days,
           sum(service_cost) over period as service_cost,
           sum(miles) over period as miles,
           sum(utilization * vehicles) over period as active_days
    from {{ ref('fleet_group_day') }}
    window period as (
        partition by fleet_group order by day
        range between interval '29 days' preceding and current row
    )
)
select day, fleet_group, group_day_key, observed_days, vehicle_days, service_cost, miles,
       {{ ratio('service_cost','miles') }} as maintenance_per_mile,
       {{ ratio('active_days','vehicle_days') }} as utilization
from rolling
