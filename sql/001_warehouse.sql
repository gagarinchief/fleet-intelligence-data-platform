CREATE TABLE dim_date(day date PRIMARY KEY, weekday int GENERATED ALWAYS AS (extract(isodow from day)::int) STORED);
CREATE TABLE dim_fleet_group(fleet_group text PRIMARY KEY, region text NOT NULL);
CREATE TABLE dim_vehicle(
  vehicle_sk text PRIMARY KEY, vehicle_id text NOT NULL, valid_from date NOT NULL, valid_to date,
  vehicle_type text NOT NULL, manufacturer text NOT NULL, model_year int NOT NULL,
  fuel_type text NOT NULL, fleet_group text REFERENCES dim_fleet_group NOT NULL,
  UNIQUE(vehicle_id,valid_from), CHECK(valid_to IS NULL OR valid_from<valid_to)
);
CREATE UNIQUE INDEX one_current ON dim_vehicle(vehicle_id) WHERE valid_to IS NULL;
CREATE TABLE vehicle_snapshot(
  day date REFERENCES dim_date, vehicle_id text, vehicle_type text NOT NULL, manufacturer text NOT NULL,
  model_year int NOT NULL, fuel_type text NOT NULL, fleet_group text REFERENCES dim_fleet_group NOT NULL,
  service_status text NOT NULL, PRIMARY KEY(day,vehicle_id)
);
CREATE INDEX vehicle_history ON vehicle_snapshot(vehicle_id,day);
CREATE TABLE fact_vehicle_day(
  day date REFERENCES dim_date, vehicle_id text, vehicle_sk text REFERENCES dim_vehicle DEFERRABLE INITIALLY DEFERRED,
  trips int NOT NULL, miles double precision NOT NULL, gallons double precision NOT NULL,
  minutes int NOT NULL, due int NOT NULL, on_time int NOT NULL, cost numeric(14,2) NOT NULL,
  downtime double precision NOT NULL, PRIMARY KEY(day,vehicle_id), CHECK(on_time BETWEEN 0 AND due)
);
CREATE TABLE fact_trip(
  trip_id text PRIMARY KEY, day date REFERENCES dim_date NOT NULL, vehicle_id text NOT NULL,
  vehicle_sk text REFERENCES dim_vehicle DEFERRABLE INITIALLY DEFERRED,
  start_timestamp timestamptz NOT NULL, end_timestamp timestamptz NOT NULL,
  distance double precision CHECK(distance>0), fuel_consumed double precision CHECK(fuel_consumed>0),
  idle_duration int, operating_duration int, CHECK(end_timestamp>start_timestamp)
);
CREATE TABLE fact_maintenance(
  maintenance_id text PRIMARY KEY, day date REFERENCES dim_date NOT NULL, vehicle_id text NOT NULL,
  vehicle_sk text REFERENCES dim_vehicle DEFERRABLE INITIALLY DEFERRED, maintenance_type text,
  scheduled_date date, completion_date date, maintenance_status text,
  maintenance_cost numeric(14,2), downtime_hours double precision, odometer_at_service double precision
);
CREATE TABLE fact_vehicle_telemetry_daily(
  day date REFERENCES dim_date, vehicle_id text, vehicle_sk text REFERENCES dim_vehicle DEFERRABLE INITIALLY DEFERRED,
  samples bigint, mean_speed double precision, peak_temperature double precision, late bigint,
  PRIMARY KEY(day,vehicle_id)
);
CREATE TABLE fact_diagnostic_event(
  event_id text PRIMARY KEY, day date REFERENCES dim_date NOT NULL, vehicle_id text NOT NULL,
  vehicle_sk text REFERENCES dim_vehicle DEFERRABLE INITIALLY DEFERRED, diagnostic_code text, severity text, event_timestamp timestamptz
);
CREATE INDEX trip_lookup ON fact_trip(day,vehicle_sk);
CREATE INDEX maintenance_lookup ON fact_maintenance(day,vehicle_sk);
CREATE INDEX diagnostic_lookup ON fact_diagnostic_event(day,severity);
CREATE INDEX day_lookup ON fact_vehicle_day(vehicle_sk,day);
CREATE VIEW fleet_daily AS
SELECT f.*, v.fleet_group,v.vehicle_type, s.service_status
FROM fact_vehicle_day f JOIN dim_vehicle v USING(vehicle_sk)
JOIN vehicle_snapshot s ON (s.day,s.vehicle_id)=(f.day,f.vehicle_id);
