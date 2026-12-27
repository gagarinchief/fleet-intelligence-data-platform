select day, vehicle_id, fleet_group, trips, miles, gallons, minutes,
       due, on_time, cost, downtime
from {{ source('warehouse', 'fleet_daily') }}
