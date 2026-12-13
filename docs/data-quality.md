# Validation and repair

The trusted [configuration](../config/quality.json) supplies Spark SQL conditions and severity thresholds. The [contracts](../schemas/contracts.json) define projection and required fields. Only completion date is optional. Paths and rule SQL come from reviewed repository files. A caller cannot supply a SQL expression through dashboard controls.

| Check | Example | Outcome |
|---|---|---|
| Schema and required | Truncated JSON, invalid timestamp or missing identifier | Quarantine the raw line |
| References | Unknown group, missing daily parent, unknown generated ID or key mismatch | Quarantine before joins |
| Range and category | 999 mph, invalid severity, out-of-bounds GPS | Quarantine |
| Business consistency | Trip duration differs from clock interval, completed service without completion date | Quarantine |
| Uniqueness | Another message with the same event ID | Count and suppress the later valid occurrence |
| Freshness and anomaly | Event age over 600 seconds or engine temperature over 105 °C | Retain and warn |
| Completeness and volume | Incorrect daily vehicle count or trips below 25% of configured fleet | Block batch publication |
| Reconciliation | Unmatched event origins, wrong target counts or mismatched trip sums | Fail the run |

Rule status is PASS for no failures, WARN for warning rules or failures within the allowed percentage, and FAIL when a blocking rule exceeds its threshold. An error-level row violation is quarantined even below the dataset threshold. Streaming error thresholds default to 100% so one poison event can be isolated even in a one-row epoch. Stream reconciliation remains strict. Lowering that threshold intentionally stops the affected epoch until remediated. Multiple rules can fail on the same row. The count of failed checks can exceed the number of rejected records.

A run stores the rule, dataset, evaluated and failed counts, severity, threshold, execution time and status. PostgreSQL generates passed and failure percentage. An empty scope has no percentage. Volume and completeness evaluate days. Execution counts describe attempts, including intentional reruns.

## Inspect and correct a live event

After `python scripts/fleet.py incident`, locate a speed failure using the local project database.

```bash
docker compose exec -T postgres psql -U fleet -d fleet -c "select origin,payload from quarantine where reason like 'range%' and dataset='telemetry' and resolved_at is null order by processed_at desc limit 1"
```

For the synthetic 999 mph example, substitute the returned origin for ORIGIN. The provided patch sets speed to zero. A real operator would first establish the correct value.

```bash
python scripts/fleet.py repair ORIGIN config/fix-speed.json
```

The launcher pauses streaming, stores the proposed JSON, emits a stable correction ID and drains available messages through the same rules. Only a verified Silver write resolves the original entry. Repeating the same pending payload uses the same ID. A conflicting pending patch is refused. A malformed original needs a complete replacement object. For batch files, fix the source generator or landing file then rerun the affected window without `--replay`. Historical batch quarantine rows are audit evidence and are not automatically closed. Resume live ingestion explicitly.

There is no human approval UI or automated inference of corrected values. The repair tool is for the isolated local dataset.
