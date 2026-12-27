# Serving model and metric definitions

```mermaid
erDiagram
  DIM_FLEET_GROUP ||--o{ DIM_VEHICLE : assigns
  DIM_FLEET_GROUP ||--o{ VEHICLE_SNAPSHOT : captures
  DIM_DATE ||--o{ VEHICLE_SNAPSHOT : dates
  DIM_VEHICLE ||--o{ FACT_VEHICLE_DAY : describes
  DIM_VEHICLE ||--o{ FACT_TRIP : describes
  DIM_VEHICLE ||--o{ FACT_MAINTENANCE : describes
  DIM_VEHICLE ||--o{ FACT_DIAGNOSTIC_EVENT : describes
  DIM_VEHICLE ||--o{ FACT_VEHICLE_TELEMETRY_DAILY : describes
  DIM_DATE ||--o{ FACT_VEHICLE_DAY : dates
  DIM_DATE ||--o{ FACT_TRIP : dates
  DIM_DATE ||--o{ FACT_MAINTENANCE : dates
  DIM_DATE ||--o{ FACT_DIAGNOSTIC_EVENT : dates
  DIM_DATE ||--o{ FACT_VEHICLE_TELEMETRY_DAILY : dates
  PIPELINE_RUN ||--o{ FACT_DATA_QUALITY : evaluates
  PIPELINE_RUN ||--o{ QUARANTINE : isolates
  PIPELINE_RUN ||--o{ DATASET_OBSERVATION : measures
```

| Table | Grain and key |
|---|---|
| dim_date | One UTC calendar date with ISO weekday |
| dim_fleet_group | Current region for one group name |
| vehicle_snapshot | One natural vehicle ID on an observed day. Retains operational status separately from type 2 history. |
| dim_vehicle | One continuous observed attribute interval for a vehicle, keyed by ID plus effective date |
| fact_vehicle_day | One vehicle on one fleet day, including inactive vehicles |
| fact_vehicle_telemetry_daily | One vehicle and event day with samples, mean speed, peak temperature and late count |
| fact_trip | One trip ID, anchored on departure day |
| fact_maintenance | One maintenance ID, anchored on scheduled date |
| fact_diagnostic_event | One accepted diagnostic ID, anchored on the UTC event date |
| fact_data_quality | One attempt, dataset and rule. Has a run foreign key and an execution timestamp. |
| dataset_observation | One dataset and attempt, with newest accepted source time and Kafka publication-to-check delay when available |
| event_window | One UTC five-minute start and stream dataset |
| pipeline_run | One execution attempt, including retries |
| quarantine | One Kafka topic, partition, offset or one hashed batch URI and payload. Identical bad batch lines share an entry. |

## Slowly changing attributes

The generator rotates some assignments on a weekly boundary. `sql/scd.sql` uses lag to detect changes and lead for exclusive end dates. Type, manufacturer, year, fuel and group create a new interval. The current version has a null end date and a unique partial index enforces one current row per vehicle. Dates between observations carry the previous known assignment until the next observed change. Disappearance is not interpreted as retirement.

A backfill can shift a version start. The loader recomputes boundaries from snapshots and relinks facts under deferred constraints in one transaction. This favors historical correctness over minimum write cost. The version key is internal and can change after a correction. Inspect `sql/analytics.sql` for the history of V0000000.

## KPI contract

| Indicator | Formula over selected vehicle-days |
|---|---|
| Total, active | Distinct vehicles, and distinct vehicles with at least one trip |
| Utilization | 100 × count of active vehicle-days / all vehicle-days |
| Fuel economy | Total trip miles / total trip US gallons |
| Preventive compliance | 100 × preventive jobs completed by scheduled date / all preventive jobs due |
| Average downtime | Sum of service hours / vehicle-days, including zero days |
| Maintenance cost | Sum of incurred costs in USD by scheduled day |
| Quality pass rate | 100 × passed rule evaluations / all evaluations in the selected execution history |

An absent denominator displays a dash. Group comparisons use the as-of fleet assignment. The built-in generator emits at most one service per day and attributes all downtime to that day. It does not model overlapping multi-day repairs. Sensor readings are synthetic samples and are not integrated to generate trip mileage. Do not mix their fuel increments with trip gallons.

## Analytical marts

See [v1.2 analytical definitions](analytics-recovery.md) for weighted window calculations, repair denominators, model dependencies and the contract on analytics.fleet_cost_30d.
