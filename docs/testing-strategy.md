# Testing strategy

Install `requirements.txt` in the host environment. Start the lightweight stack before Docker tests. Use the default 120 vehicles and a disposable project without other producers while testing.

| Command from the repository root | Scope |
|---|---|
| `python scripts/fleet.py test` | Pure generation, injected faults, calendar boundaries, policy, retry, failure logging and KPI checks. Writes host coverage and JUnit XML under reports. |
| `python scripts/fleet.py integration` | Publishes sample inputs and faults. Exercises Kafka callback plus assigned-offset consumption, MinIO stat, PySpark, Delta, writer exclusion, references, gates, SCD2 warehouse loading and KPI totals recomputed directly from the default synthetic source. |
| `python scripts/fleet.py recover` | Host pytest runs Compose jobs, SIGKILL and restart, nested lake assertions and a pre-commit fault followed by replay. Writes reports/e2e.xml. |
| `python scripts/fleet.py airflow` then `python scripts/fleet.py dag 2026-01-12` | Executes the real DAG against the one-day interval ending January 12. |
| `docker compose exec -T dashboard python tests/e2e/check_dashboard.py` | Checks each section, KPI count and Atlantic group filtering against published sample data. |
| `python -m pytest tests/performance` | Checks the arithmetic and completeness of a captured result. Use BENCH_REPORT to select another JSON file. |
| `ruff check .` and `ruff format --check .` | Import order, error patterns, unused code and formatting |
| `python scripts/docs_check.py` | Local links, required pages, code fences and interview question count |

The default pytest collection is intentionally limited to unit tests. Integration fixtures write to the demo project, including sample-day replacement and Kafka incident records. They do not drop databases. The recovery command stops the live project stream at the end. Use `python scripts/fleet.py stream` to start both continuous services again.

The fast GitHub Actions workflow runs Python checks and applies SQL against an ephemeral PostgreSQL service. The manually dispatched platform workflow builds the real stack, exercises recovery and runs the DAG. CI does not deploy infrastructure or publish images. Remote GitHub execution requires a repository push by the owner.

Coverage is measured in the unit-test interpreter. Docker and dashboard execution are checked separately and do not contribute to that percentage. Failure injection intentionally writes a FAILED run even when the enclosing pytest assertion passes.
