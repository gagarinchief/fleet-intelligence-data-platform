# Troubleshooting the local demo

| Symptom | First check and action |
|---|---|
| Cannot connect to the Linux Docker engine | Start Docker Desktop with WSL2. Wait for `docker info` to return server information. |
| Compose mentions run init | Run `python scripts/fleet.py init` in the checkout. The launcher creates .env only when absent. An existing empty password requires a value before startup. Preserve the credentials of existing volumes. |
| Build times out | Check access to Docker Hub, the Go module proxy, GitHub codeload, PyPI and Maven Central. Rerun up. The first MinIO compile can be slow. |
| Port already allocated | Set UI_PORT, MINIO_PORT or AIRFLOW_PORT in .env to a free port, then recreate the relevant service. Benchmarks reserve 29001 while active. |
| Kafka cannot write bootstrap.checkpoint.tmp | Check `docker compose logs permissions kafka`. Run the ownership job with `docker compose run --rm --no-deps permissions`, then up. It targets project volumes. |
| Spark prints ps: command not found or a native Hadoop warning | The slim image lacks procps and native Hadoop libraries. These warnings occurred on successful runs. Check the subsequent exception, exit code and persisted attempt. |
| No fleet data | Run sample. Confirm fact_vehicle_day has rows. Select All published dates or Latest fleet day. Refresh the browser after the run. |
| Stream moving but yesterday's figures unchanged | Five-minute events are updated independently. Refresh the affected daily partitions after generating or landing master data. |
| Airflow has no scheduled runs | Start airflow, check both health endpoints and unpause fleet_daily. The default schedule waits for a closed UTC day. |
| Another driver is active | Inspect `docker compose ps` and recent operations. Finish or stop the existing writer before retrying. Do not remove checkpoints to bypass the guard. |
| Failed batch after fault injection | Expected in recover. Verify a later SUCCESS on the same window and compare the fact fingerprint. For manual recovery see [reliability](reliability.md). |
| JVM or container killed | Inspect Docker memory, use smaller dates, reduce SPARK_CORES and run one workload at a time. Do not reuse a differently sized fleet under the same checkpoint. |
| Window count trails Silver | Check age, the event-time watermark and both query progress logs. An idle source may leave a window open. |
| Recovery lab times out | Ensure no other producer publishes to these topics, wait for initialization, and inspect stream logs. The lab assumes the default rules and a reasonably synchronized UTC clock. |

Use `python scripts/fleet.py inspect` for a read-only inventory. The displayed file counts include old Delta versions. Never infer active row counts from physical file counts. Use the date-filtered warehouse queries or a Delta reader.
