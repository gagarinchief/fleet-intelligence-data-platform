with recent as (
    select * from {{ source('warehouse','fleet_daily') }}
    where day > (select max(day) from {{ ref('fleet_group_day') }}) - 30
)
select vehicle_id, sum(due-on_time) as missed_jobs, sum(downtime) as downtime_hours,
       sum(cost) as service_cost
from recent
group by vehicle_id
having sum(due-on_time)>0 or sum(downtime)>8
