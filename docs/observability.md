# Operations guide

Pipeline observability shows elapsed time, last successful completion, errors, per-attempt counts and stream throughput. Data quality shows the validation register, rejected and suppressed counts, freshness findings and reconciliation. The dashboard reads the latest 250 attempts. Quarantine inventory and last-success timestamps use the whole database.

```bash
docker compose ps
docker compose logs --tail 40 stream producer
docker compose exec -T postgres psql -U fleet -d fleet -c "select pipeline,status,window_id,received,processed,rejected,duplicates,written,round(seconds::numeric,2) from operations order by started desc limit 12"
```

Application logs are one-line JSON with a run ID. Framework messages from Java, Kafka and Airflow may also appear. Spark emits query progress including watermark and state operators. Use the same window and run ID in SQL. Spark can scan a frame more than once, so business counts use the explicit validation aggregation.

| Field | Interpretation |
|---|---|
| received | Raw input lines or Kafka messages in the attempt |
| processed | Accepted unique source rows, including reference rows in batch |
| rejected | Rows with at least one error-level issue |
| duplicates | Otherwise valid rows suppressed by key |
| written | Stream origins verified in Silver or accepted vehicle, trip and maintenance rows published. Excludes reference and derived facts. |
| quality_seconds | Elapsed validation, aggregation, result persistence and quarantine phase. Includes work triggered by Spark lazy evaluation. |
| freshness_seconds | Largest measured Kafka timestamp minus event time. Batch source dates are explicit and this field is null there. |
| rows_per_second | Received divided by measured attempt seconds. Stream callbacks exclude JVM startup and the second query. |
| seconds | Wall duration from database start to finish, null for unresolved or interrupted attempts |

The dataset_health view measures current age in minutes from the newest accepted event timestamp or batch day at midnight UTC across successful runs. The latest check is separate, so yesterday's backfill cannot reset the age of an older source. A stream observation subtracts the mean Kafka publication timestamp of all rows in the epoch for that dataset from the database statement time after validation. This includes queue time and computation through rule reporting. It excludes the final Silver merge and dashboard render. It assumes synchronized clocks. Runs before migration 003 have no such samples.

Event age measures producer delay. A stalled producer can have no fresh rows from which to compute it. Check last successful wall time separately. An empty stream has no new recorded attempt. The container heartbeat checks the driver's loop. Confirm data movement with advancing offsets and successful windows.

If processing stalls, compare topic end offsets with stream progress, inspect recent errors and look for a failed rule. A quality gate needs a source fix or a reviewed rule change. A SQL failure should trigger a bounded replay. Query `event_window` to distinguish raw ingestion from the second query's progress. The platform does not send external alerts.

## Prometheus and Grafana

Run `python scripts/fleet.py metrics` after startup. [Grafana](http://localhost:13000/d/fleet-health/fleet) loads ten panels from [checked-in configuration](../monitoring/dashboards/fleet.json). [Prometheus](http://localhost:19090/alerts) evaluates four alert rules. Inspect `up{job="fleet"}` first if charts are empty.

- `fleet_kafka_lag` subtracts the next offset recorded for a successfully processed Silver partition from the broker end offset. Only observed partitions appear. Missing series can indicate a new or stalled partition. Use the broker offsets and Spark checkpoint together when diagnosing gaps.
- `fleet_quality_ratio` measures passing rule evaluations in the latest observed run per dataset. Several failed rules can refer to the same rejected row.
- `fleet_failed_runs_24h` includes intentionally injected failures. Match them to a window and run ID before treating them as incidents.
- `fleet_work_orders_open` counts current orders with OPEN status. Run the [CDC example](platform-extensions.md) to create a traceable order.

Use `python scripts/fleet.py lineage` to read the OpenLineage event journal. Match the event UUID to the run ID in `pipeline_run`. A FAIL event can follow a partial lake write. Inspect the affected window before replay.
