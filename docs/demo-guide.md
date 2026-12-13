# Interview runbook

## Prepare off camera

Follow [installation](deployment.md). Use a dedicated demo checkout with FLEET_SIZE=120 and the default rules.

```bash
python scripts/fleet.py demo
python scripts/fleet.py airflow
python scripts/fleet.py inspect
```

The first command creates credentials if needed, builds the stack, pauses any existing demo stream, processes 14 days of checked-in synthetic source data, injects a new Kafka scenario and processes today's UTC batch. It opens [the dashboard](http://localhost:18501). The sample is synthetic historical input. The quality, timestamps and processing measurements are actual executions. For just the dashboard use up and sample. For an automated walkthrough use `python scripts/fleet.py interview` with the host dependencies installed. It runs the demo, inventory, fast checks, Airflow DAG and recovery lab. Allow build time separately.

## Recruiter walkthrough · 2–3 minutes

| Time | Show | Explain |
|---|---|---|
| 0:00–0:35 | Architecture in the README | Two input patterns share quality controls and serve one dashboard. |
| 0:35–1:20 | Fleet analytics, January window, all groups | 1,266 of 1,680 vehicle-days were active, yielding 75.4% utilization. Of 123 preventive jobs due, 100 were on time. A vehicle can work once during the fortnight while staying idle on other days. Filter Atlantic to show the denominator changing. |
| 1:20–2:05 | Data quality, Findings, then Reconciliation | A malformed payload can trigger several checks. An isolated row is counted once. Show a passed source-to-target check. |
| 2:05–2:40 | Pipeline observability, latest successful executions | Explain why metrics come from actual attempts and why a deliberately failed test appears in history. Close with the measured large run and its scope. |

## Technical walkthrough · 10–15 minutes

1. **0–2 minutes.** Start `python scripts/fleet.py stream`. Use `docker compose logs --tail 8 producer stream` and `docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092`. Offset growth demonstrates actual keyed publication. Discuss per-partition order and client retries.
2. **2–4 minutes.** Run `python scripts/fleet.py inspect`. Follow Bronze, Silver and Gold prefixes, then switch to recent five-minute windows. The first update can take multiple triggers. Explain the second Spark checkpoint. Pause with `python scripts/fleet.py pause`.
3. **4–6 minutes.** Run `python scripts/fleet.py incident`. Show the two topics, malformed payloads and a late event. Use the quarantine query in [data quality](data-quality.md). The latest epoch may include pending live input, so use the isolated recovery test for exact counts.
4. **6–8 minutes.** Run `python scripts/fleet.py dag 2026-01-12`. Open [Airflow](http://localhost:18080) and inspect the six tasks and their logs. Show the dbt build and the reconciled snapshot. This command uses Airflow's local DAG test executor. For an actual scheduled run unpause the DAG before the presentation. Explain why the live stream has no daily task.
5. **8–10 minutes.** Run `docker compose exec -T postgres psql -U fleet -d fleet -c "select vehicle_id,fleet_group,valid_from,valid_to from dim_vehicle where vehicle_id='V0000000' order by valid_from"`. Compare group history and daily facts, then refresh Latest fleet day and expand diagnostics.
6. **10–14 minutes.** Start `python scripts/fleet.py recover`. While it runs, show the [recovery diagram](reliability.md), the current and previous epochs and the SQL rollback test. Expect a controlled stack trace followed by a successful replay and two passing host tests. A slower machine can use prepared evidence and run the test beforehand.
7. **Final minute.** Run `python scripts/fleet.py test` and discuss what remains outside host coverage. Show [benchmark evidence](performance.md). Stop the demo using `python scripts/fleet.py stop` when finished.

To recapture images on a populated stack, install `playwright==1.52.0` and run `python -m playwright install chromium` followed by `python scripts/screenshots.py`. Alternatively set BROWSER_CHANNEL to chrome for installed Chrome. Set UI_PORT in the host environment for custom ports. The screenshot script updates the three Streamlit captures after rendering. For the [extended demo](platform-extensions.md), start metrics and CDC, run an incident, wait for a scrape, then run `python -m scripts.grafana_screenshot` to refresh the Grafana capture.
