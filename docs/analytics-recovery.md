# Fleet Intelligence v1.2

## Analytical graph

```mermaid
flowchart LR
  A[(fleet_daily)] --> B[stg_vehicle_day]
  C[(fact_maintenance)] --> D[stg_maintenance]
  B --> E[int_vehicle_operations]
  D --> E
  B --> F[fleet_group_day]
  F --> G[fleet_cost_30d]
  E --> H[vehicle_reliability]
  F -->|as-of date| H
  B --> I[service_priorities]
  F -->|as-of date| I
  G --> J[Streamlit]
  H --> J
  I --> J
  K[(Run and quality records)] --> L[quality_by_run]
  M[(dim_vehicle)] --> N[observed_assignments snapshot]
```

[Eight models](../analytics/models), six sources, one snapshot, one dashboard exposure and 30 dbt tests share the analytics schema. The [macros](../analytics/macros/metrics.sql) centralize null-safe division, calendar cutoffs and the reusable in_bounds test. The cost view enforces column names and PostgreSQL types. Open **Fleet analytics → Maintenance costs and reliability** after running the sample.

| Metric | Definition |
|---|---|
| Maintenance per mile | Sum of reported service costs divided by total miles for a group over the current day and preceding 29 calendar days. Zero miles yields null. Fuel and labor outside the source are excluded. |
| Utilization | Daily active vehicle-days summed across the window divided by all observed vehicle-days. Missing dates have no weight. |
| Mean repair hours | Downtime recorded on completed repair jobs divided by their count. Open and preventive jobs are excluded. |
| Operating hours per repair | Operating minutes divided by 60 and then by recorded repairs, including open repairs. A vehicle without repairs has a null ratio. |
| Downtime rank | Descending dense rank by total downtime, then repair count. Rank one needs the most attention. |

The reliability model uses the latest published operating day as its anchor. Vehicle-days are joined only after repair records are aggregated by vehicle and date. The synthetic sources lack failure start and recovery timestamps, so the repair metrics are proxies. Avoid interpreting them as measured MTBF or time to restore service.

## Correcting an older day

Refresh the warehouse first. If the corrected record is already in PostgreSQL, rebuild the affected source date with an exclusive end.

```bash
python scripts/fleet.py dbt 2026-01-06 2026-01-07
python scripts/fleet.py dbt --action docs
python scripts/fleet.py export
```

The existing incremental model replaces the interval within a transaction. The rolling view reads the refreshed group-days and therefore reflects corrections in later windows without a second incremental watermark. The [cost reconciliation](../analytics/tests/reconcile_cost.sql) compares the full published history with daily facts and catches a refresh of the wrong interval. A failed data test can leave committed models visible. Correct the source or rebuild the affected range before exporting. A full dbt build without dates handles multiple disconnected corrections.

The [SQL fixture](../tests/dbt_window.sql) uses a transaction and rolls back. It checks zero miles, unequal group sizes, gaps, inclusion of the day 29 days earlier and exclusion of the day 30 days earlier.

## Failure lab

Run from the root after building the images with the standard launcher. Allow time for service health checks, Kafka delivery timeouts and object-store retries.

```bash
python scripts/fleet.py up
python scripts/fleet.py failures
```

The [host runner](../scripts/failure_lab.py) generates a unique Compose project and starts its own PostgreSQL, Kafka and MinIO volumes. A real Spark batch loads the 120-vehicle sample and dbt builds the marts. Stops and teardown target only that project. The command writes reports/failures.json on success. Run the internal drill module only through the launcher because it deliberately modifies its disposable fixtures.

| Fault | Required evidence |
|---|---|
| PostgreSQL stopped | Warehouse verification fails with OperationalError. Reconciliation passes after restart. |
| MinIO stopped | Landing validation exhausts retries. The 56-object manifest passes after restart. |
| Kafka stopped | Producer reports undelivered data. A fresh publication receives broker acknowledgement after restart. |
| Truncated landing object | An eight-byte replacement fails the size gate. Original bytes are restored in a finally block and the manifest is checked again. |
| Late cost correction | A wrong date range fails reconcile_cost. Rebuilding the correct day updates all affected windows, a repeated build is idempotent and restoration returns the baseline. |

The runner compares an ordered fingerprint of the complete vehicle-day view before and after each outage. Detection starts after the stop command completes. Recovery covers explicit service restart, readiness, rerunning the failed probe and fingerprint verification. The results include container launch overhead. Kafka checks publication only. Use the separate [recovery suite](reliability.md) for checkpoint restart and transactional replay. The injected truncation tests the size gate, which cannot detect arbitrary content corruption. These measurements describe a local single-host exercise.

## Captured recovery measurements

[Local JSON report](../benchmarks/failures.json) from one isolated run. All three checks matched the original 1,680 vehicle-days and 1,266 trips.

| Dependency | Error detected after stop | Restart through verified recovery |
|---|---:|---:|
| PostgreSQL | 9.281 s | 5.454 s |
| MinIO | 38.890 s | 6.453 s |
| Kafka | 31.422 s | 9.328 s |

The manifest rejected the truncated object. The test restored 2,604 bytes. A ten-unit cost correction on January 6 changed 13 group-day windows through January 18. The first corrected rebuild and verification took 4.148 seconds. Repeating the build returned the same values. Undoing the correction restored the baseline.
