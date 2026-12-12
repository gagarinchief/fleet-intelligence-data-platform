# Fleet Intelligence

**An independent data engineering project for fleet analytics, quality control and recovery.** All vehicles and business records are synthetic. Everything runs locally.

How can a dispatcher trust a utilization report when sensors send duplicate messages, maintenance is overdue and a batch fails midway through publication? This project connects the numbers on the dashboard to the raw inputs, validation results and recovery tests.

- **Live events.** Python publishes vehicle-keyed telemetry and diagnostic events to Kafka. Two checkpointed Spark queries retain raw data, isolate invalid messages, merge accepted events and update five-minute windows.
- **Daily reporting.** Airflow orchestrates bounded Spark jobs over Delta Lake on MinIO. PostgreSQL stores vehicle history, trip and maintenance facts, telemetry summaries and quality evidence.
- **Verified recovery.** A repeatable 19-message incident yielded 13 accepted events, five quarantined rows and one duplicate. One accepted event was deliberately late. A forced restart and an injected SQL rollback were tested.
- **Measured scale.** A local 100,000-vehicle workload processed 2,576,412 batch rows in 221.25 seconds. [Read the methodology and raw measurements](docs/performance.md).

[Two-minute demo](docs/demo-guide.md) · [Test record](IMPLEMENTATION_STATUS.md) · [Delivery report](DELIVERY_REPORT.md) · [Interview materials](docs/career-portfolio.md)

![Streamlit fleet analytics from the processed January sample](docs/assets/fleet.png)

The historical sample contains 1,680 vehicle-days. Of those, 1,266 had trips, so utilization was 75.4%. Of 123 preventive jobs due, 100 were completed on time, or 81.3%. These figures come from the same warehouse queries used by Streamlit.

## Quick Start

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
```

Bronze preserves payloads and origin. Silver enforces typed fields, reference membership and business keys. Gold summarizes vehicle-days, fleet groups, diagnostics and quality. Delta uses Parquet objects. SQL publication stages rows with COPY, rebuilds as-of vehicle assignments and reconciles totals before commit. See [architecture](docs/architecture.md), [data flow](docs/data-flow.md) and [the dimensional model](docs/data-model.md).

| Layer | Runtime |
|---|---|
| Ingestion | Python 3.11.11, Kafka 3.9.1 KRaft, confluent-kafka 2.10.0 |
| Processing | Spark 3.5.5, Delta 3.3.2, Java 17, Hadoop 3.3.4 |
| Orchestration and storage | Airflow 2.10.5, MinIO, PostgreSQL 16.9 |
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
python -m pip install -r requirements.txt
python scripts/fleet.py test
python scripts/fleet.py integration
python scripts/fleet.py recover
python scripts/fleet.py benchmark small
```

The local checks passed 24 unit tests, eight service integration tests, two end-to-end scenarios and a nested Delta verification. A separate dashboard test exercised filtering. GitHub Actions has lightweight push checks and an opt-in Docker workflow. See [testing](docs/testing-strategy.md) for exact commands, test scope and coverage limits.

## Limits and next steps

The single-broker, single-machine design has no high availability. Full-history lookups, coalesced local writes and driver-side warehouse loads constrain scaling. Benchmark rates describe finite workloads. Simulated sensor readings and trip accounting have different grains. The development stack is private and unauthenticated at the dashboard. AWS migration is documented only. See [observability](docs/observability.md) and [troubleshooting](docs/troubleshooting.md) for operational guidance.
