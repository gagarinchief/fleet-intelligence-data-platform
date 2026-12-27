# Testing strategy

The [Standalone smoke job](../.github/workflows/spark.yml) builds the Spark image and runs local, one-worker and two-worker queries. It validates aggregates, SQL plans and actual task counts through the History Server API. The [full benchmark](distributed-spark.md) uses five repetitions per case. The performance tests also verify the stored summaries.

Install `requirements-dev.txt` in the host environment. Start the lightweight stack before Docker tests. Use the default 120 vehicles and a disposable project without other producers while testing.

| Command from the repository root | Scope |
|---|---|
| `python scripts/fleet.py test` | Pure generation, injected faults, calendar boundaries, policy, retry, failure logging and KPI checks. Writes host coverage and JUnit XML under reports. |
| `python scripts/fleet.py integration` | Publishes sample inputs and faults. Exercises Kafka callback plus assigned-offset consumption, MinIO stat, PySpark, Delta, writer exclusion, references, gates, SCD2 warehouse loading and KPI totals recomputed directly from the default synthetic source. |
| `python scripts/fleet.py failures` | [Isolated outage and correction tests](analytics-recovery.md) with dependency restarts and warehouse fingerprints. |
| `python scripts/fleet.py coverage` | Isolated Docker project with real Spark jobs, SQL rollback, quarantine repair, dbt, Parquet export, registry and Debezium. Creates and disposes its own test volumes. Requires port 29008. |
| `python scripts/fleet.py recover` | Host pytest runs Compose jobs, SIGKILL and restart, nested lake assertions and a pre-commit fault followed by replay. Writes reports/e2e.xml. |
| `python scripts/fleet.py airflow` then `python scripts/fleet.py dag 2026-01-12` | Executes the real DAG against the one-day interval ending January 12. |
| `docker compose exec -T dashboard python tests/e2e/check_dashboard.py` | Checks each section, KPI count and Atlantic group filtering against published sample data. |
| `python -m pytest tests/performance` | Checks the arithmetic and completeness of a captured result. Use BENCH_REPORT to select another JSON file. |
| `ruff check .` and `ruff format --check .` | Import order, error patterns, unused code and formatting |
| `python scripts/docs_check.py` | Local links, required pages, code fences and interview question count |

The default pytest collection is intentionally limited to unit tests. Integration fixtures write to the demo project, including sample-day replacement and Kafka incident records. They do not drop databases. The recovery command stops the live project stream at the end. Use `python scripts/fleet.py stream` to start both continuous services again.

[Fast checks](../.github/workflows/ci.yml) runs Python checks, applies SQL and builds dbt against ephemeral PostgreSQL. It validates Terraform with a mock provider, Prometheus configuration and rendered Kubernetes resources. The dbt smoke build checks schema compatibility on empty inputs and applies a rolled-back SQL fixture for sparse days and weighted ratios. The [manual Docker workflow](../.github/workflows/platform.yml) exercises populated data, coverage, recovery, three DAGs and dashboard filtering. The launcher checks the final DAG state even if the CLI returned zero. The disposable GitHub-hosted Linux runner releases unused Android SDK space when needed and clears intermediate build layers after image creation. It stops the sample stack while the isolated coverage project runs, then resumes the same volumes. These runner-only cleanup steps are absent from local commands. CI does not deploy resources or publish images.

Host coverage measures the unit-test process alone. Docker coverage combines host-equivalent unit tests, integration tests and instrumented Python job processes. Reports are written to `reports/docker` with an 85% statement threshold. Both scopes target `src` and `dashboard.kpi`. SQL, JVM execution, scripts, UI rendering, dbt, external services and separate recovery runs are outside the coverage denominator. The two percentages overlap and cannot be added. Failure injection intentionally writes a FAILED run even when the enclosing pytest assertion passes.

## v1.3 cloud pipeline

Run [the v1.3 checks](aws-pipeline.md) for source-to-Parquet agreement on MinIO, schema validation and AWS control flow with simulated service responses. The cloud package sits outside the existing src and dashboard.kpi coverage denominator. The Docker acceptance workflow runs the local implementation only.
