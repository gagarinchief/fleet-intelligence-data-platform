# Implementation log
The workspace started empty on Windows 10 with Docker Desktop, WSL2, Java 17 and Python 3.11/3.12. All services are local. No commits or pushes.

## Plan and gates
1. Bootstrap pinned containers, topic creation, MinIO and databases. Check service readiness.
2. Generate keyed, deterministic JSON and Kafka faults. Check reproducibility and delivery.
3. Build a trip slice and Kafka stream in Spark. Check offsets, schema and window output.
4. Materialize Delta layers and transactional marts. Compare keys and totals.
5. Apply configurable quality gates, quarantine, repair and recovery tests.
6. Schedule logical windows and persist measured operations. Run the DAG.
7. Display real results and test the dashboard.
8. Exercise automated checks, incidents and benchmarks. Configure CI.
9. Document evidence, walkthroughs and portfolio materials. Review acceptance criteria.

## 1 · Bootstrap verified
Built all three images. Compose config validated. Kafka initially lacked write permission on the named volume. Added an ownership job and verified healthy Kafka, PostgreSQL and MinIO, bucket creation and two three-partition topics. Built MinIO at the release commit because binary distribution endpoints were unavailable. Spark image pip check passed.

## 2 · Sources verified
Ten pytest checks passed. Published 14 days of compressed inputs and sent a fixed incident set. Broker end offsets summed to 19 across telemetry (17) and diagnostics (2). The producer recovered automatically from initial coordinator startup.

## 3 · Processing slice verified
Two Docker integration checks passed. Spark parsed historical trips from gzip, wrote and read Bronze Delta on MinIO, and consumed real Kafka records including malformed input. Both trigger modes and a separate event-time window query are wired for the sink phase. Stateful restart checks follow after schema migration.

## 4 · Trip vertical slice verified
Applied both SQL migrations, then built daily Silver and Gold partitions, loaded dimensions and trip/service facts, and reconciled trip totals in PostgreSQL. The mart integration test passed with 1,680 vehicle-days, including changing group assignments. Streaming facts require a refresh for the corresponding UTC date.

## 5 · Quality and recovery verified
18 unit checks passed. The first 19-message incident yielded 13 accepted, 5 quarantined and 1 duplicate. Fixed a freshness counter that counted null timestamps as late. A separate process resumed epoch 1, handling just 20 new messages including a corrected speed. It resolved the original quarantine entry and reported 1 late, 1 duplicate and 5 rejected. The window sink contained 25 events across both epochs, excluding two late arrivals. Injected a pre-commit exception, verified 1,266 trips survived rollback, then successfully replayed Bronze with the same count. Metrics from the initial exploratory run predate the freshness correction.

## 6 · Orchestration and metrics verified
Airflow metadata migration, DAG discovery and a real three-task dags test succeeded. A test date of 2026-12-12 used [2026-12-11, 2026-12-12) and independently reconciled 120 vehicle-days. Observed SUCCESS and FAILED records, elapsed time, validation results, counts and window updates in PostgreSQL. The stream is independent of the DAG.

## 7 · Presentation verified
A second DAG test refreshed the event date and published four diagnostics. Streamlit AppTest rendered all three sections with no exceptions. Browser acceptance captured three real Chrome screenshots after fixing clipped axes and card spacing. The January sample reported 75.4% active vehicle-days, 12.6 mpg and 81.3% on-time preventive service. 19 unit tests passed including KPI denominators.

## 8 · Automated checks and performance
Fast suite 24 passed with 30% statement coverage (host process only). Five initial Docker integration tests passed. Expanded service checks are tracked below. Both host end-to-end scenarios passed in 186.70 s, plus the nested lake assertions. The test stopped the continuous job with SIGKILL between completed epochs, restarted it with queued data and verified window counts. Dashboard filter AppTest passed. Docker scheduler and webserver both healthy. Fast CI and opt-in acceptance workflows configured, no remote run. Separate 1,000 and 10,000 vehicle profiles completed. Added writer exclusion after reviewing manual vs scheduled overlaps, and configured row quarantine without blocking a tiny streaming epoch. Large profile and clean-room rerun in progress at this gate.

## 9 · Final verification and documentation

- Fresh-volume initialization, sample processing, Kafka incident, warehouse refresh, dashboard AppTest and both recovery scenarios passed again. The second recovery suite completed in 143.12 seconds plus launcher preparation. The nested lake assertion passed. Additional service checks brought integration to eight passing tests.
- Airflow ran a scheduled interval successfully alongside continuous streaming. The producer flushed 803 messages on graceful stop. A subsequent refresh showed 99 diagnostic facts and telemetry summaries for 120 vehicles on the current day. The demo stream and DAG schedule were paused after validation.
- All three finite profiles ran successfully. The 100,000-vehicle profile processed 2,576,412 batch rows in 221.248441 seconds. The 50,374-message finite backlog took 16.710494 seconds of ingest callbacks. Raw measurements and container samples are under benchmarks. Performance report arithmetic passed for each profile.
- Created the English README, required technical pages, three decision records, diagrams, recruiter and engineering scripts, 48 interview questions and a separate delivery report. The screenshots are Playwright captures from the running Streamlit app.
- Current limitations include single-machine storage, single-broker retention, no cross-sink transaction, bounded local resource and code coverage evidence, and no verification of AWS, remote CI or cross-host availability. GitHub workflows have been written for the owner to run. No external publication was attempted.
- Local benchmark and clean-check services were stopped. Their volumes were retained. The demo data and main dashboard remain available. No repository commits were created.

## Final regression
Added migration 003 for dataset age and Kafka publication-to-validation latency. Confirmed all six source times and two distinct Kafka delay observations after running the incident and current-day batch. A historical DAG test for 2026-01-12 succeeded and did not move the newest accepted dates backward. The original measurements predate these extra observations. Rechecked warehouse fuel economy, service compliance, cost, downtime and utilization against separately generated sample totals. All 24 unit and eight integration tests passed. The final recovery rerun passed both scenarios in 145.43 seconds, including a separate passing Delta test. Ruff, migration smoke SQL, documentation and Compose checks passed. See the [verification snapshot](docs/assets/verification.json).
