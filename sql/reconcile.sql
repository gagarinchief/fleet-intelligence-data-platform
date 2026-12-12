WITH totals AS (
 SELECT day,vehicle_id,count(*) AS trips,sum(distance) AS miles,sum(fuel_consumed) AS gallons
 FROM fact_trip GROUP BY 1,2
)
SELECT count(*) FROM fact_vehicle_day f FULL JOIN totals t USING(day,vehicle_id)
WHERE day >= %s AND day < %s AND (f.vehicle_id IS NULL OR f.trips<>coalesce(t.trips,0)
 OR abs(f.miles-coalesce(t.miles,0))>0.0001 OR abs(f.gallons-coalesce(t.gallons,0))>0.0001);
