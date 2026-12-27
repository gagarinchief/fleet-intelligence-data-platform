# Spark Standalone and History Server

The optional Compose profile runs Spark 3.5.5 in client mode on one Docker host. Each worker offers one core and 2 GiB to Spark. The driver requests one 1536 MiB executor per available worker. The driver and master use the private Compose network. Only the two web interfaces bind to host loopback.

```mermaid
flowchart LR
  D[Batch or benchmark driver] -->|submit| M[Standalone master]
  M --> W1[Worker 1]
  M --> W2[Worker 2]
  M --> W3[Worker 3]
  W1 & W2 & W3 <-->|tasks and results| D
  W1 & W2 & W3 <-->|Delta and S3A| L[(MinIO)]
  D -->|batch publication| P[(PostgreSQL)]
  D -->|event logs| V[(sparklogs volume)]
  V --> H[History Server]
  H -->|REST| B[Benchmark validation]
```

## Run the fleet batch

Start Docker and use Python 3.11 from the repository root. Start with two workers on smaller machines. Avoid running multiple drivers during comparisons.

```bash
python scripts/fleet.py up
python scripts/fleet.py cluster 3
python scripts/fleet.py generate 2026-01-05 2026-01-19
python scripts/fleet.py distributed 2026-01-05 2026-01-19
docker compose run --rm --no-deps spark python -m src.warehouse.verify 2026-01-05 2026-01-19
python scripts/fleet.py dbt 2026-01-05 2026-01-19
```

For a previously loaded sample use **distributed 2026-01-05 2026-01-19 --replay** instead of generating and reading landing files. Both modes write the same Delta paths and warehouse tables as the local batch. The writer lock prevents simultaneous batch publication. Scheduled Airflow and continuous streaming retain their local execution and checkpoint settings.

- [Spark Master](http://127.0.0.1:18081) shows worker registration, resource allocation and application state. Internal worker links resolve inside Docker.
- [History Server](http://127.0.0.1:18082) replays the event volume. Open a completed application, then inspect Executors, Stages and SQL. The [application list](http://127.0.0.1:18082/api/v1/applications) also supports scripted checks.
- Override SPARK_MASTER_PORT and SPARK_HISTORY_PORT in the private .env if needed. Keep these unauthenticated services on a trusted host. Treat event logs as sensitive because they may include SQL and paths.

## Scaling experiment

```bash
python scripts/fleet.py scale
python scripts/fleet.py scale --rows 100000 --repeat 1 --workers 2
python scripts/fleet.py cluster-stop
```

The first command requires three idle workers. The smaller smoke run needs two. Each invocation replaces reports/scale.json on success. Use a positive multiple of 10,000 rows and 1 to 100 measured repetitions. Start the desired maximum number of workers once. The harness limits each application to its requested cores. All comparisons use the same generator, 24 fact partitions, three dimension partitions and 12 shuffle partitions before adaptive coalescing.

The [trial](../scripts/spark_trial.py) creates three million synthetic trip rows in the JVM and joins them to 10,000 vehicles. Each of four groups must receive 750,000 trips. An independent arithmetic check verifies the exact mileage for each group. Each topology uses a fresh Spark application. Each query shape gets one warm-up and five measurements in fixed order. The clock includes plan construction, join, aggregation and collection of four group totals. JVM startup, storage, Delta writes and warehouse publication are outside the timed interval.

The [runner](../benchmarks/scale.py) checks executor participation and reads physical plans from the completed History Server application. A missing executor, incorrect aggregate or unexpected join strategy fails the run. The report retains individual timings, median, nearest-rank p95, rows per second, completed and failed tasks, shuffle bytes and garbage collection milliseconds. Executor counters include warm-ups and all query shapes in the application. With five samples the reported p95 equals the maximum.

## Captured results

Median elapsed milliseconds on one Docker Desktop host. [Raw measurements](../benchmarks/scale.json) include 60 timings and 72 verified plans including warm-ups.

| Execution | Sort-merge with AQE | Broadcast with AQE | Sort-merge without AQE |
|---|---:|---:|---:|
| Local, three threads | 487 | 165 | 394 |
| One worker | 1,166 | 379 | 1,065 |
| Two workers | 839 | 345 | 794 |
| Three workers | 874 | 304 | 657 |

Broadcast had the lowest median for this small lookup table. Increasing the cluster from one to three workers reduced its median by 19.9%. Local execution was fastest for all three variants. Adaptive sort-merge took slightly longer on three workers than on two. The measurements include fixed-order warm-up effects, inter-process communication and host contention. Workers have one CPU each while the local JVM uses three Spark threads. These results cannot establish production capacity or multi-host scaling.

The separate distributed Bronze replay processed 3,155 inputs with 56 reference rows, 3,099 published records and zero rejections. SQL verification reconciled 1,680 vehicle-days. Three executors completed 59, 48 and 58 tasks with zero failed tasks. The measured 40.03 seconds include application startup and publication. A second replay on the same volumes took 43.64 seconds and reconciled the same counts.

## Recovery

Stop or resize workers only when applications are idle. Use the cluster command again to restore the requested count. If the driver exits during publication, inspect the run record and use the [recovery procedure](reliability.md) before replaying the affected window. If history is unavailable, check the volume permissions and recent service logs.

```bash
docker compose logs --tail 40 spark-history spark-master spark-worker
docker compose restart spark-history
python scripts/fleet.py cluster 3
```

Stopping the profile preserves the event volume. History can take several seconds to reindex. Event files accumulate until removed by an operator. The full project reset deletes the event volume along with all demo data. A local cluster cannot protect against loss of the Docker host. The [CI smoke workflow](../.github/workflows/spark.yml) exercises local, one-worker and two-worker queries without requiring external storage.
