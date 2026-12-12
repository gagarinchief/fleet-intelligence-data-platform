-- Deferred fact references allow corrections to split, join or move a historical interval.
CREATE TEMP TABLE versions ON COMMIT DROP AS
WITH marked AS (
 SELECT *, ROW(fleet_group,vehicle_type,manufacturer,model_year,fuel_type)
    IS DISTINCT FROM lag(ROW(fleet_group,vehicle_type,manufacturer,model_year,fuel_type))
    OVER (PARTITION BY vehicle_id ORDER BY day) AS changed
 FROM vehicle_snapshot
), boundaries AS (
 SELECT vehicle_id || '@' || to_char(day,'YYYYMMDD') AS vehicle_sk, vehicle_id,
    day AS valid_from, lead(day) OVER (PARTITION BY vehicle_id ORDER BY day) AS valid_to,
    vehicle_type,manufacturer,model_year,fuel_type,fleet_group FROM marked WHERE changed
) SELECT * FROM boundaries;
DELETE FROM dim_vehicle v WHERE NOT EXISTS (SELECT FROM versions n WHERE n.vehicle_sk=v.vehicle_sk);
UPDATE dim_vehicle v SET valid_to=s.valid_to FROM versions s
  WHERE s.vehicle_sk=v.vehicle_sk AND v.valid_to IS NULL AND s.valid_to IS NOT NULL;
INSERT INTO dim_vehicle SELECT * FROM versions
ON CONFLICT(vehicle_sk) DO UPDATE SET valid_to=excluded.valid_to, vehicle_type=excluded.vehicle_type,
 manufacturer=excluded.manufacturer, model_year=excluded.model_year, fuel_type=excluded.fuel_type, fleet_group=excluded.fleet_group;
