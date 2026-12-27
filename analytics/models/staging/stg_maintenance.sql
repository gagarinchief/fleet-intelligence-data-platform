select maintenance_id, day, vehicle_id, maintenance_type = 'Repair' as is_repair,
       maintenance_status = 'Completed' as is_closed, downtime_hours, maintenance_cost
from {{ source('warehouse', 'fact_maintenance') }}
