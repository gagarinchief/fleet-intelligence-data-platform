# Fleet Intelligence

**A fleet analytics platform inspired by my experience working with a similar system in production.**

At my current company, I work with a data platform that supports fleet operations. I built Fleet Intelligence independently to show how I approach problems such as duplicate sensor readings, late data and recovery after a failed batch. Using synthetic data lets me share the code and reproduce failures without exposing proprietary code or business records.

All benchmarks, screenshots and recovery results in this repository come from runs of Fleet Intelligence. They describe the public project only.

How can a dispatcher trust a utilization report when sensors send duplicate messages, maintenance is overdue and a batch fails midway through publication? This project connects the numbers on the dashboard to the raw inputs, validation results and recovery tests.

- **Live events.** Python publishes vehicle-keyed telemetry and diagnostic events to Kafka. Two checkpointed Spark queries retain raw data, isolate invalid messages, merge accepted events and update five-minute windows.
- **Daily reporting.** Airflow orchestrates bounded Spark jobs over Delta Lake on MinIO. PostgreSQL stores vehicle history, trip and maintenance facts, telemetry summaries and quality evidence.
- **Work order changes.** Debezium captures PostgreSQL inserts, updates and deletes. Schema Registry and Avro preserve the data contract. SQL exposes history and the current open orders.
- **Analytics and operations.** dbt builds tested marts. Three Airflow DAGs handle daily processing, replay and audits. Prometheus and Grafana expose operational measurements. OpenLineage events connect runs to datasets.
- **Verified recovery.** A repeatable 19-message incident yielded 13 accepted events, five quarantined rows and one duplicate. One accepted event was deliberately late. A forced restart and an injected SQL rollback were tested.
- **Distributed Spark.** A Standalone master schedules up to three worker containers. The [v1.1 benchmark](docs/distributed-spark.md) compares local execution and one to three executors with 60 measured queries. History Server verifies the physical plans and executor activity.
- **Measured scale.** A local 100,000-vehicle workload processed 2,576,412 batch rows in 221.25 seconds. [Read the methodology and raw measurements](docs/performance.md).

[Platform extensions](docs/platform-extensions.md) · [Two-minute demo](docs/demo-guide.md) · [Test record](IMPLEMENTATION_STATUS.md) · [Delivery report](DELIVERY_REPORT.md) · [Interview materials](docs/career-portfolio.md)

![Streamlit fleet analytics from the processed January sample](docs/assets/fleet.png)

The historical sample contains 1,680 vehicle-days. Of those, 1,266 had trips, so utilization was 75.4%. Of 123 preventive jobs due, 100 were completed on time, or 81.3%. These figures come from the same warehouse queries used by Streamlit.

## Quick Start

The default workflow runs locally. AWS publication and Kubernetes deployment are opt-in.

Use Docker Desktop with Linux containers or Docker Engine with Compose v2 and Python 3.11. Run from the repository root. First launch downloads dependencies and compiles the pinned MinIO source release. For a dashboard-only run, the launcher uses the Python standard library.

```bash
python scripts/fleet.py up
python scripts/fleet.py sample
```

Open [Fleet Intelligence](http://localhost:18501). The sample command processes two weeks of prepared source files. For the incident and live paths use the following commands after startup.

```bash
python scripts/fleet.py incident
python scripts/fleet.py inspect
python scripts/fleet.py airflow
python scripts/fleet.py dag 2026-01-12
python scripts/fleet.py stream
```

Use **Refresh data** for new measurements. Select **Latest fleet day** for the current batch. The live producer runs until paused. The daily scheduler is initially paused to keep demonstrations repeatable. Enable it from [Airflow](http://localhost:18080) or follow [deployment](docs/deployment.md). The launcher generates a private .env. Keep it out of Git.

```bash
python scripts/fleet.py pause
python scripts/fleet.py stop
```

For the single-command guided workflow install the host dependencies in a virtual environment and run `python scripts/fleet.py interview`. It includes a controlled service interruption and an intentional pre-commit failure in the local demo project. See the [walkthrough](docs/demo-guide.md) for a shorter version. Shell entry points are `bash scripts/fleet.sh up` and `.\scripts\fleet.ps1 up`.

## v1.3 AWS trip pipeline

[Serverless analytics](docs/aws-pipeline.md) processes synthetic trip files through S3, EMR Serverless, Glue Data Catalog and Athena. Terraform defines the infrastructure. After local startup, run `python scripts/fleet.py cloud-local` to execute the same PySpark transformation on MinIO. The [local result](benchmarks/cloud-local.json) reconciles 1,266 trips over 14 UTC days. Live AWS deployment and billing remain unverified.

## v1.2 Analytics and failure recovery

Open **Maintenance costs and reliability** in Fleet analytics to compare trailing 30-day costs per mile and utilization. The vehicle table ranks downtime and separates completed repairs from open work. [Model definitions and recovery steps](docs/analytics-recovery.md) cover eight dbt models, a schema contract, reusable macros and 30 data tests.

After setup run `python scripts/fleet.py failures` to exercise three dependency outages, a truncated object and a correction to an older accounting day in a disposable project. The [measured run](benchmarks/failures.json) caught a refresh of the wrong interval and verified 13 corrected rolling totals without duplicates.

## Spark v1.1

After loading the sample, start the optional cluster, replay Bronze and compare execution plans.

```bash
python scripts/fleet.py cluster 3
python scripts/fleet.py distributed 2026-01-05 2026-01-19 --replay
python scripts/fleet.py scale
```

Open [Master](http://127.0.0.1:18081) and [History Server](http://127.0.0.1:18082). The [runbook](docs/distributed-spark.md) covers resource sizing, result validation and shutdown. On the three-million-trip join, median broadcast times were 165 ms locally, 379 ms with one worker and 304 ms with three workers on the same host.

## Explore the platform

After loading the sample, run these optional commands. The first inserts a temporary work order, updates and deletes it, then verifies that a separate order remains open.

```bash
python scripts/fleet.py cdc-demo
python scripts/fleet.py metrics
python scripts/fleet.py lineage
python scripts/fleet.py export
```

Open [Grafana](http://localhost:13000/d/fleet-health/fleet) with `admin` and `GRAFANA_PASSWORD` from .env. The sample and incident populate the metrics. The export writes a verified aggregate Parquet snapshot to MinIO. See the [operator guide](docs/platform-extensions.md) for dbt, replay, Terraform, S3, Athena and Kubernetes.

![Grafana panels populated by the local Prometheus exporter](docs/assets/grafana.png)

## Architecture

```mermaid
flowchart LR
  P[Python producer] --> K[Kafka]
  K --> SS[Spark streaming]
  A[Airflow] --> F[Daily source files]
  F --> B[Spark batch]
  SS --> R[(Bronze on MinIO)]
  B --> R
  R --> V[Shared validation]
  V --> Q[(Quarantine and quality)]
  V --> S[(Silver Delta)]
  S --> W[Watermarked windows]
  S --> G[(Gold Delta)]
  S --> PG[(PostgreSQL)]
  G --> PG
  Q --> PG
  W --> PG
  PG --> D[Streamlit and Plotly]
  PG --> M[dbt marts and snapshot]
  M --> D
  M --> X[Group-day Parquet]
  O[Orders WAL] --> C[Debezium]
  C --> T[Kafka JSON to registered Avro]
  T --> PG
  PG --> E[Exporter]
  K --> E
  E --> PR[Prometheus] --> GF[Grafana]
```

Bronze preserves payloads and origin. Silver enforces typed fields, reference membership and business keys. Gold summarizes vehicle-days, fleet groups, diagnostics and quality. Delta uses Parquet objects. SQL publication stages rows with COPY, rebuilds as-of vehicle assignments and reconciles totals before commit. See [architecture](docs/architecture.md), [data flow](docs/data-flow.md) and [the dimensional model](docs/data-model.md).

| Layer | Runtime |
|---|---|
| Ingestion | Python 3.11.11, Kafka 3.9.1 KRaft, confluent-kafka 2.10.0 |
| Processing | Spark 3.5.5, Delta 3.3.2, Java 17, Hadoop 3.3.4 |
| Orchestration and storage | Airflow 2.10.5, MinIO, PostgreSQL 16.9 |
| Analytics and CDC | dbt Core 1.9.8, dbt-postgres 1.9.0, Debezium 3.1.2.Final, Schema Registry 7.9.1 |
| Monitoring and lineage | Prometheus 3.4.1, Grafana 11.6.1, OpenLineage Python 1.27.0 |
| Interface and checks | Streamlit 1.45.1, Plotly 6.1.2, pytest, Ruff, GitHub Actions |

[Version pins and compatibility evidence](docs/deployment.md) · [Design decisions](docs/engineering-decisions.md)

## Data quality and recovery

[Configurable rules](config/quality.json) distinguish row rejection, advisory findings and blocking gates. A malformed record retains its raw payload and origin. A corrected event receives a traceable ID and goes back through Kafka. [Repair instructions](docs/data-quality.md) explain the policy.

![Validation register and quality trends from actual runs](docs/assets/quality.png)

Live windows use a ten-minute watermark. A separate arrival-age rule keeps deliberately late records out of the live counts while Silver preserves them for historical recomputation. Kafka offsets, Delta commits and SQL publication have independent recovery boundaries. This project makes no end-to-end exactly-once claim. [Recovery procedures](docs/reliability.md) describe what the tests prove.

![Throughput, failures and execution history from the running stack](docs/assets/operations.png)

## Test and reproduce

In an activated Python 3.11 virtual environment with the stack running, use the following commands. The integration and recovery commands intentionally modify the synthetic demo and stop the live services.

```bash
python -m pip install -r requirements-dev.txt
python scripts/fleet.py test
python scripts/fleet.py integration
python scripts/fleet.py coverage
python scripts/fleet.py recover
python scripts/fleet.py benchmark small
```

The v1.2 checks passed 57 unit tests and nine integration tests. Earlier recovery tests covered two end-to-end scenarios and a nested Delta assertion. The isolated Docker suite measured **92% statement coverage** of `src` and `dashboard.kpi`. Host unit tests alone measured 36%. Thirty dbt data tests passed. Earlier runs verified all three Airflow DAGs. [GitHub Actions](https://github.com/gagarinchief/fleet-intelligence-data-platform/actions) runs checks on push and has an opt-in Docker workflow. See [testing](docs/testing-strategy.md) for exact commands, test scope and coverage limits.

## Limits and next steps

The single-broker, single-machine design has no high availability. Full-history lookups, single-partition event merges and driver-side warehouse loads constrain scaling. Benchmark rates describe finite workloads. Simulated sensor readings and trip accounting have different grains. The development stack is private and unauthenticated at the dashboard. A temporary local Kubernetes cluster served both UI replicas and ran the dbt tests. AWS publication and a multi-node deployment remain unverified. See [observability](docs/observability.md) and [troubleshooting](docs/troubleshooting.md) for operational guidance.
