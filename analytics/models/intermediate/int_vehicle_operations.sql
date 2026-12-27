with service as (
    select day, vehicle_id,
           count(*) filter (where is_repair) as repairs,
           count(*) filter (where is_repair and is_closed) as completed_repairs,
           sum(downtime_hours) filter (where is_repair and is_closed) as repair_hours
    from {{ ref('stg_maintenance') }}
    group by day, vehicle_id
)
select v.*, coalesce(s.repairs, 0) as repairs,
       coalesce(s.completed_repairs, 0) as completed_repairs,
       coalesce(s.repair_hours, 0) as repair_hours
from {{ ref('stg_vehicle_day') }} v
left join service s using (day, vehicle_id)
