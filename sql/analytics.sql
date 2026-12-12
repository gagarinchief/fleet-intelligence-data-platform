-- Utilization at the vehicle-day grain and weighted fuel economy.
SELECT day,fleet_group,round(100*avg((trips>0)::int),1) AS active_pct,
 sum(miles)/nullif(sum(gallons),0) AS mpg, sum(on_time)::float/nullif(sum(due),0) AS compliance
FROM fleet_daily GROUP BY 1,2 ORDER BY 1,2;
-- Trips retain the assignment effective on their operating date.
SELECT t.day,v.vehicle_id,v.fleet_group,v.valid_from,v.valid_to,t.distance
FROM fact_trip t JOIN dim_vehicle v USING(vehicle_sk) WHERE v.vehicle_id='V0000000' ORDER BY 1;
