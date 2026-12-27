with actual as (
    select day, fleet_group, sum(cost) as service_cost
    from {{ source('warehouse','fleet_daily') }}
    group by day, fleet_group
)
select day, fleet_group
from actual a full join {{ ref('fleet_group_day') }} m using (day, fleet_group)
where a.service_cost is distinct from m.service_cost
