# Local installation and deployment boundary

Use Docker Desktop with Linux containers and the WSL2 backend on Windows, or Docker Engine with Compose v2 on Linux. Use Python 3.11 for the launcher and host tests. The verified machine had 24 logical CPUs and about 46.6 GiB available to Docker. On a smaller machine start with lightweight mode, avoid concurrent jobs and watch Docker memory. Allow several GB of disk headroom and internet access during the initial build for Python packages, Maven JARs, base images and Go modules.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
python scripts/fleet.py init
python scripts/fleet.py up
python scripts/fleet.py sample
```

On Bash, use `python3 -m venv .venv` then `source .venv/bin/activate`. The same Python commands work. Wrappers are `.\scripts\fleet.ps1 up` and `bash scripts/fleet.sh up`. If activation is restricted, invoke the virtual environment's python executable directly.

The launcher writes a private, ignored .env with randomly generated passwords when absent. Leave the password lines in the example blank. Do not replace credentials while retaining initialized database volumes. Change ports in .env before startup if required. The dashboard is at [localhost:18501](http://localhost:18501), MinIO console at [localhost:19001](http://localhost:19001), and optional Airflow at [localhost:18080](http://localhost:18080). Use MINIO_ROOT_USER and MINIO_ROOT_PASSWORD for MinIO. Airflow uses admin and AIRFLOW_PASSWORD. The dashboard requires no sign-in and ports bind only to loopback. Keep the environment private.

## Modes and ownership

For the optional Spark master, scaled workers, event volume and History Server see [Spark Standalone](distributed-spark.md).

- `up` builds pinned images, waits for storage and Kafka, creates bucket/topics, applies ordered SQL files once and starts the dashboard. The source is mounted read-only. Restart the dashboard after code edits.
- `stream` starts continuous ingestion and a producer. `pause` stops both without removing state. A running producer keeps creating data, so stop it after the demo.
- `airflow` migrates the metadata database and runs scheduler and webserver. Unpause the DAG in the UI or with `docker compose exec -T scheduler airflow dags unpause fleet_daily`. The DAG runs daily on the closed interval. For immediate testing use the launcher’s dag command.
- `metrics` starts the exporter, Prometheus and Grafana. `cdc-demo` starts and tests work order replication. [Additional modes](platform-extensions.md) cover the analysis and infrastructure tools.
- `stop` stops this project's containers and retains data. Run `up` again before adding optional services.

### Destructive reset

`python scripts/fleet.py reset --delete-volumes` removes this Compose project's database, MinIO, Kafka, checkpoints, Airflow logs, CDC source, Prometheus samples and Grafana state. Only use it when the whole demo can be discarded. Benchmark projects are isolated. A single database reset without the matching lake and broker state is unsafe.

## Version and compatibility record

| Component | Pin |
|---|---|
| Python / JVM | 3.11.11 in job and dashboard images, Temurin 17.0.15+6 |
| Spark / Scala line | PySpark 3.5.5, connector suffix 2.12 |
| Delta | delta-spark, delta-storage and JVM artifact 3.3.2 |
| Kafka | Apache broker 3.9.1, Spark SQL and token provider 3.5.5, Java client 3.4.1, commons-pool2 2.11.1, confluent-kafka 2.10.0 |
| S3A | Hadoop client and hadoop-aws 3.3.4, AWS SDK bundle 1.12.262 |
| Object server | [MinIO source revision](https://github.com/minio/minio/tree/9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a), October 15, 2025 release, Go 1.24.9, minio-py 7.2.15 |
| Orchestration and SQL | Airflow 2.10.5, PostgreSQL 16.9, psycopg 3.2.9 |
| UI | Streamlit 1.45.1, Plotly 6.1.2, pandas 2.2.3 |
| Checks | pytest 8.3.5, pytest-cov 6.1.1, Ruff 0.11.12, optional Playwright 1.52.0 |

The [Delta release matrix](https://docs.delta.io/releases/) documents the Spark 3.5 / Delta 3.3 pairing. [Spark's Kafka connector](https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html) requires a matching artifact. The build checks the bundled Hadoop version, verifies Maven checksums and runs pip check. Actual consumption, checkpoint restart, S3A Delta reads and writes and Airflow tasks exercised this combination. Direct packages and runtime artifacts are pinned. Transitive Python dependencies and base-image tags are not a complete reproducible supply-chain lock. A source build of MinIO identifies itself as DEVELOPMENT.GOGET. Consult its upstream AGPL terms before redistribution. This repository distributes the build recipe.

## Optional AWS integration

See [EMR Serverless and Glue](aws-pipeline.md) for the v1.3 transformation, IAM scope, local testing and recovery.

The [aggregate export and Terraform guide](platform-extensions.md) covers the implemented S3 and Athena path. The default uses MinIO. No AWS resources were created during local verification.

### Future migration of the complete Delta lake

Migrating the underlying Delta tables would require further changes. Make the bucket and prefix configurable, replace the endpoint-specific Python initialization and landing client with a regional S3 client, remove local path-style and disabled TLS settings and use a temporary role credential provider. Grant only the bucket operations required by the job. Keep checkpoint locations durable. Test read-after-write, list, rename assumptions, IAM failure and concurrent commits before migration. Copy a snapshot including Delta logs and data files while writers are quiescent. Reconcile version, key counts, aggregates and replay behavior in an isolated prefix before switching consumers. Retain the single-writer rule unless a tested multi-writer coordination strategy is installed.
