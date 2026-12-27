# Measured workload results

See [v1.1 Spark scaling results](distributed-spark.md) for repeated join timings, executor counters and the separate distributed batch replay. The profiles below measure the original local pipelines.

Three single runs on December 12, 2026 used separate, initially empty Compose projects. Hardware was an AMD Ryzen 9 7900X3D, 24 logical CPUs, about 95 GiB host RAM, Windows 10 build 19045 and Docker Desktop with a WSL2 Linux engine 28.0.4 reporting 50,047,991,808 bytes. Spark used local[3], 3 GiB driver heap and a 6 GiB job container limit. See [component pins](deployment.md). The machine also ran development tasks. These captures predate the final per-dataset freshness instrumentation in migration 003. A new run includes that extra measurement. These observations do not establish capacity or a service level.

| Captured JSON | Vehicles × days | Target base events/s | Kafka rows | Accepted | Rejected | Duplicates | Callback seconds | Input rows/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [Small](../benchmarks/small.json) | 1,000 × 3 | 100 | 505 | 480 | 20 | 5 | 9.596 | 52.6 |
| [Medium](../benchmarks/medium.json) | 10,000 × 7 | 500 | 5,041 | 4,806 | 194 | 41 | 9.697 | 519.9 |
| [Large](../benchmarks/large.json) | 100,000 × 14 | 2,000 | 50,374 | 48,144 | 1,856 | 374 | 16.710 | 3,014.5 |

| Profile | Producer start through window query exit | Batch source rows | Batch seconds | Stream / batch validation seconds | Bucket bytes | Highest sampled container memory |
|---|---:|---:|---:|---:|---:|---:|
| Small | 22.891 s | 5,510 | 18.544 | 1.543 / 4.457 | 1,352,814 | 1.60 GiB |
| Medium | 28.078 s | 128,906 | 31.729 | 1.901 / 9.172 | 26,967,176 | 2.015 GiB |
| Large | 50.578 s | 2,576,412 | 221.248 | 4.253 / 58.350 | 528,892,380 | 4.176 GiB |

## Method

The harness generates daily files ending on the UTC run day. A finite producer emits 500, 5,000 or 50,000 base events plus injected duplicates. It finishes before the Spark available-now job starts. For each profile divide received rows by summed callback durations, including validation, Bronze and Silver work and reconciliation. The large backlog used two epochs. Spark startup, idle trigger time and window materialization are excluded from that rate. The producer-to-window duration includes those steps and producer pacing. It measures completion of the set. It cannot provide a per-event percentile or a sustained streaming throughput estimate.

Batch time starts after generation and includes Spark startup, validation, Delta transformations, PostgreSQL publication and quality summary. Timed validation includes lazy upstream execution. An incremental CPU cost would require a paired run with validation disabled. Bucket size counts object bytes including logs and landing files, excluding PostgreSQL, Kafka, volumes and filesystem overhead. Docker stats samples include individual CPU and memory values. CPU can exceed 100% across multiple cores and peaks between observations may be missed.

## Spark comparison on identical input

The [before and after record](../benchmarks/spark-comparison.json) uses the same seed (41), 10,000 vehicles, three Spark cores and the UTC interval from January 5 through January 11, 2026. Each run used a separate empty Compose project. Both read 128,935 rows. PostgreSQL agreed on 70,000 vehicle-days, 52,544 trips, on-time and due service counts, cost, miles and gallons.

| Implementation | Batch wall time |
|---|---:|
| Initial revision `e4bd6d5` | 33.174 s |
| Optimized batch before lineage journaling | 27.081 s |

The observed difference was 6.09 seconds, or 18.4% less elapsed time in this single pair. Startup, cache and host activity can affect the result. Repeat the trials before interpreting the difference as an expected improvement. The published medium profile above uses different dates.

The [vehicle-day calculation](../src/batch/gold.py) groups the typed Silver rows once, using filtered aggregates for vehicles, trips and maintenance. This removes two joins and retains idle vehicles. Daily outputs distribute dates across up to the configured core count. Adaptive shuffle coalescing remains enabled. Streaming caches each micro-batch before checking for emptiness and releases it in a finally block.

To compare the same workload, set `FLEET_SIZE=10000`, `SEED=41` and `SPARK_CORES=3` in a fresh project per revision. Build each revision separately, run `python scripts/fleet.py generate 2026-01-05 2026-01-12` followed by `python scripts/fleet.py batch 2026-01-05 2026-01-12` and record the successful run's `duration_seconds`. Compare the sums from `fleet_daily` before interpreting timings. Do not mix these volumes with the default 120-vehicle sample.

## Reproduce

After `python scripts/fleet.py up` run one profile at a time.

```bash
python scripts/fleet.py benchmark small
python scripts/fleet.py benchmark medium
python scripts/fleet.py benchmark large
```

Results go to `reports/PROFILE.json`. Set BENCH_REPORT to that path and run `python -m pytest -q tests/performance`. The harness stops each project's services and retains its volumes for inspection. If a profile's original volumes exist, it adds a random suffix to the project name to avoid stale input and prints the new name. To deliberately discard only an old small benchmark use `docker compose -p fleet-bench-small --profile "*" down -v`. Substitute the corresponding project suffix only after verifying the project name. This is destructive. Each run uses a fresh event namespace and UTC time. Counts and durations may differ.

For exact batch dates use the captured started timestamp and profile length with the generate and batch commands. Keep FLEET_SIZE fixed within a project. The largest measured run exercises a single-machine bottleneck in driver-side COPY and full-history type 2 reconstruction. A production evaluation should measure repeated warm and cold trials, broker lag and event-level latency under sustained simultaneous ingestion.
