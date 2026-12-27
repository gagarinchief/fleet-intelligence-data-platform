select * from {{ ref('vehicle_reliability') }}
where completed_repairs > repairs
   or (completed_repairs = 0) <> (mean_repair_hours is null)
   or (repairs = 0) <> (hours_per_repair is null)
