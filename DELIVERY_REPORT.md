# Fleet Intelligence delivery report

Original verification on December 12, 2026 with subsequent v1.1 through v1.3 results below. Independent project, exclusively synthetic inputs. Repository name `fleet-intelligence-data-platform`. The default deployment is local. [GitHub Actions](https://github.com/gagarinchief/fleet-intelligence-data-platform/actions) records repository checks.

## 1. Architecture

Python publishes telemetry and diagnostics to Kafka. Spark archives raw messages and merges validated events into Delta Lake on MinIO. A separate query maintains five-minute PostgreSQL windows. Airflow schedules daily input generation, PySpark transformations, type 2 dimension processing and reconciliation. Streamlit reads only the resulting SQL data. dbt builds group-day metrics and service priorities. Debezium, Kafka and registered Avro carry operational changes. Prometheus, Grafana and OpenLineage provide monitoring and traceability. See [system boundaries](docs/architecture.md) and the [extensions guide](docs/platform-extensions.md).

## 2. Technology versions

Python 3.11.11, Java 17.0.15, Kafka 3.9.1, PySpark 3.5.5, Scala 2.12 artifacts, Delta 3.3.2, Hadoop 3.3.4, AWS SDK bundle 1.12.262, Airflow 2.10.5, MinIO October 2025 release source, PostgreSQL 16.9, Streamlit 1.45.1 and Plotly 6.1.2. The [compatibility record](docs/deployment.md) includes client, test and connector pins.

## 3. Repository map

| Location | Responsibility |
|---|---|
| `src/generators` and `src/ingestion` | Deterministic sources, gzip landing and producer |
| `src/streaming`, `src/batch`, `src/lake.py` | Checkpointed jobs, partition writes and Gold transformations |
| `config`, `schemas`, `src/data_quality` | Typed contracts, thresholds, quarantine and correction |
| `sql`, `src/warehouse`, `src/observability` | Migrations, historical joins, COPY, reconciliation and measured runs |
| `airflow/dags`, `docker`, `compose.yaml` | Bounded workflow, runtime builds and service topology |
| `analytics`, `src/cdc`, `src/cloud` | dbt models, snapshot and tests, work orders and aggregate export |
| `monitoring`, `infra/aws`, `infra/k8s` | Grafana, Prometheus, Terraform resources and Kubernetes manifests |
| `dashboard`, `sample`, `docs/assets` | Warehouse UI, prepared inputs and actual browser captures |
| `scripts`, `tests`, `benchmarks`, `.github/workflows` | Launchers, validation, experiment records and automation |

## 4. Capabilities

The platform handles eight deliberate source faults, quality thresholds, valid-but-late messages, windowed counts, correction lineage, historical reruns and transactional rollback. It serves fleet utilization, fuel efficiency, maintenance compliance, downtime, diagnostic events, quality and execution history. [The data model](docs/data-model.md) defines every grain and metric.

## 5. Startup

Start Docker, change to the repository directory and run `python scripts/fleet.py up` then `python scripts/fleet.py sample`. Open [localhost:18501](http://localhost:18501). The combined `demo` command adds an incident and current-day refresh. [Installation](docs/deployment.md) covers generated credentials, Airflow and Windows or Bash wrappers.

## 6. Test results

| Scope | Observed result |
|---|---|
| Fast checks | 63 passed, 36% host-only statement coverage of src and dashboard.kpi |
| Docker integration | 10 passed, including keyed Kafka round-trip, actual Delta/MinIO and PostgreSQL history |
| Docker coverage | 861 of 935 statements covered in src and dashboard.kpi, 92.09%, including instrumented jobs. The minimum is 85%. |
| AWS pipeline | [Local Spark and MinIO run](docs/aws-pipeline.md) reconciled 14 daily totals. AWS API request shapes and mock Terraform plans passed offline checks. |
| Analytics | 30 dbt data tests passed on eight models and a snapshot. The isolated sample exported and reconciled 56 rows and 1,266 trips in MinIO. |
| CDC | Verified insert, update, delete and remaining active order through Debezium, Avro and SQL. |
| Monitoring and infrastructure | Prometheus target up, ten Grafana panels, four valid alert rules, four mock Terraform tests and three valid Kubernetes resources. |
| Kubernetes | Local single-node cluster, 2/2 replicas, Service HTTP 200, both app filters verified and 11 passing tests from the CronJob template. |
| Failure injection | [Five scenarios](docs/analytics-recovery.md) passed on isolated services, including a late correction affecting 13 group-day rows. |
| Recovery | 2 passed on the original project and 2 on a fresh-volume rerun, with a nested lake test each time |
| Airflow | Daily, backfill and quality audit DAG tests passed. The initial daily version also ran on schedule. Health checks passed for webserver and scheduler. |
| Dashboard | Three tabs rendered, Atlantic filter reduced vehicle count, three browser screenshots captured |
| Benchmarks | Arithmetic checks passed against each of the three JSON reports |
| Local infrastructure | Clean Compose project brought up PostgreSQL, Kafka, MinIO and Streamlit. Continuous ingestion ran alongside scheduled processing. |

The [extended checks](docs/assets/extensions.json) retain the pre-v1.1 baseline. The original [verification snapshot](docs/assets/verification.json) contains sanitized JUnit results, unit coverage counts, actual Airflow runs, database observations and the sample KPI inputs.

The initial rollback test retained 1,266 sample trips and the replay returned the same count. The live producer flushed 803 messages on shutdown. One corrected event was verified in Silver and resolved in quarantine. The [implementation log](IMPLEMENTATION_STATUS.md) records issues found and fixed.

## 7. Measured results

The [v1.1 Standalone comparison](docs/distributed-spark.md) covers 60 measured queries and 12 warm-ups. Two three-worker replays reconciled 1,680 vehicle-days each. The runs took 40.03 and 43.64 seconds on existing volumes. The earlier finite profiles follow.

| Vehicles | Batch rows | Batch seconds | Kafka rows | Callback seconds |
|---:|---:|---:|---:|---:|
| 1,000 | 5,510 | 18.54 | 505 | 9.60 |
| 10,000 | 128,906 | 31.73 | 5,041 | 9.70 |
| 100,000 | 2,576,412 | 221.25 | 50,374 | 16.71 |

Each row describes one local finite workload measured before the final source-age instrumentation was added. The large producer-to-window duration was 50.58 seconds, including startup and producer pacing. [Full measurements and methodology](docs/performance.md) distinguish this from callback duration and sustained throughput.

## 8. Presentation

Use [the demo guide](docs/demo-guide.md) for a 2–3 minute recruiter presentation or 10–15 minute engineering walkthrough. Install `requirements-dev.txt` before `python scripts/fleet.py interview`. An already prepared stack can be inspected with `python scripts/fleet.py inspect`. Run `python scripts/fleet.py stop` to stop services without removing persistent data.

## 9. Known limitations

One broker and one local driver per job, synthetic reference domain, history-wide key lookups and dimension recalculation, daily refresh of event facts, separate lake and warehouse commit boundaries, limited host unit coverage and local credentials. A source build of MinIO was necessary after binary endpoints failed. The demo retains operational attempts, including deliberately failed runs.

## 10. Unverified scope

Live AWS publication, managed Kubernetes, multi-node failover, sustained load capacity, other host operating systems and crashes at every possible commit boundary were not verified. The automated lab interrupts a stream between epochs. The recorded measurements do not support a production SLA.

## 11. Recommended resume bullets

- Implemented a Kafka and Spark fleet platform with Delta Lake on MinIO and Airflow-managed daily processing.
- Built reusable PySpark quality controls, traceable quarantine, event repair and source-to-target SQL reconciliation.
- Verified stream checkpoint recovery, warehouse rollback and replay using Docker-backed pytest scenarios.
- Processed 2.58 million synthetic batch rows in 221.25 seconds in a local 100,000-vehicle benchmark.

[Portfolio materials](docs/career-portfolio.md) include six complete bullets, LinkedIn and GitHub copy, pitches and 48 technical questions with answers.

## 12. Suggested commit message

`feat: extend fleet analytics with dbt, CDC, observability and deployment tooling`
