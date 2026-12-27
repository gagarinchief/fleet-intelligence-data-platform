# Delivery and failure recovery

```mermaid
flowchart TD
  K[Kafka checkpoint] --> A[Append raw epoch]
  A --> V[Validate and quarantine]
  V --> M[Merge unseen event IDs]
  M --> R[Reconcile origins]
  R --> C[Commit checkpoint]
  A -->|Crash| F[Restart same checkpoint]
  M -->|Crash| F
  F --> K
  D[Daily batch] --> T[Write bounded lake partitions]
  T --> P[Stage SQL and reconcile]
  P -->|Failure| B[Rollback and replay Bronze]
  B --> T
  P -->|Success| U[Commit facts]
```

An idempotent producing client reduces transport retries in one session. It cannot recognize a second business send. The consumer resumes the offsets in its Spark checkpoint. A fresh query uses earliest available offsets. Spark progress is independent of normal consumer group offset commits. Retention gaps can still prevent recovery.

Within a frame the earliest valid broker timestamp, partition and offset wins per dataset and event ID. A known ID from a different origin is suppressed. A repeat of the original origin is allowed through validation for replay, then an insert-only merge prevents a second fact. Conflicting bodies for an ID are not reconciled as updates. A full historical key lookup costs more as the table grows. Duplicate detection is independent of the window watermark.

The window query uses its own checkpoint and upserts complete counts keyed by start and dataset. Do not delete one checkpoint in isolation. Epoch IDs belong to one query history. Reusing an old application transaction ID with a fresh epoch sequence can cause Delta to ignore writes.

## Run the failure lab

Use a dedicated local stack. `python scripts/fleet.py recover` pauses production, refreshes the current day, drains backlog and deliberately kills the project stream **between completed epochs**. It queues another incident, starts the same service, checks the next epoch and tests database rollback.

| Evidence | Assertion |
|---|---|
| Duplicate and malformed input | 19 messages yield 13 good, 5 invalid, 1 repeated. Raw truncation survives in Bronze. |
| Late policy | One valid delayed event remains in Silver. Exactly 12 records contribute to windows in each controlled set. |
| Restart | The next checkpoint epoch increases, new windows add another 12 and stored event keys stay unique. |
| Failed batch | An injected exception occurs after staging and SQL validation, before commit. The previous fingerprint survives. |
| Replay | The same input is rebuilt from Bronze. Trip counts, active vehicles, distance and cost compare equal. |

For a targeted rerun use `python scripts/fleet.py batch 2026-01-05 2026-01-19 --replay`. For corrected landing data omit the replay flag. Avoid running the incident lab across UTC midnight because it checks the current event date.

## Guarantees and limits

There is no distributed transaction across Kafka, multiple Delta tables and PostgreSQL. Delivery is at least once within retained input and recoverable checkpoints. Keyed sinks and bounded replacements make reruns converge. Monitoring counts attempts and can include a replay. A driver lost after committing the warehouse but before writing its quality summary may show a failed attempt with business facts already published. Reprocess the full window.

Session advisory locks prevent overlapping cooperating drivers while the lock connection survives. A new owner flags abandoned RUNNING rows as failed without inventing a completion timestamp. Retry connection creation up to DB_ATTEMPTS, default four, with capped exponential delay. An interrupted write rolls back and the caller reruns it. If PostgreSQL itself is unreachable before a run starts, rely on container and Airflow logs. The test does not prove mid-commit crash safety, broker failover or disaster recovery.

## Spark Standalone recovery

Check Spark Master for idle workers before resubmitting. A stopped history service can reindex retained events without rerunning the batch. Restarting a driver requires an explicit replay after verifying affected Delta and PostgreSQL state. See the [cluster runbook](distributed-spark.md).

## Dependency and data fault tests

Use the [failure lab](analytics-recovery.md) to stop private fixtures, validate specific client errors and measure recovery. The lab also tests a damaged landing object and an incorrect incremental refresh window.
