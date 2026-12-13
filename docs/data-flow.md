# Data flow and replay boundaries

All processing windows use UTC and an exclusive end. The sample covers January 5 through 18, 2026. Each file is reproducible gzip JSON Lines with a zero modification time. The generator seeds each day independently so a single-date rerun does not depend on earlier random draws.

```mermaid
flowchart TB
  L[Landing files by date] --> B[Bronze daily snapshot]
  B --> C[Parse and trim strings]
  C --> D{Rules and key rank}
  D -->|Rejected| Q[(Quarantine)]
  D -->|First valid key| S[Silver batch]
  D -->|Repeated key| X[Duplicate metrics]
  S --> G[Vehicle-day and group KPIs]
  G --> T[Stage via COPY]
  T --> U[Rebuild changed intervals and reconcile]
  U --> F[Commit dimensions and facts]
  Q -->|Correct source and rerun| L
```

## Layout in s3a://fleet

| Prefix | Contents and update rule |
|---|---|
| `landing/YYYY-MM-DD/` | vehicles, trips, maintenance and groups JSON gzip files |
| `bronze/batch` | Raw line, URI, source day, ingestion timestamp and SHA-256 origin. Day replacement retains history through Delta versions while those files exist. |
| `bronze/events` | Raw value, broker key, timestamp, partition and offset. Delta application transaction IDs deduplicate retries of one checkpoint epoch. |
| `silver/batch` | Daily validated rows with a dataset discriminator and a shared typed schema. Fields belonging to other datasets are nullable. |
| `silver/events` | Insert-only keyed merge on dataset and event ID. Contains late records and Kafka origin. |
| `gold/vehicle_day` and `gold/fleet_group` | Daily utilization, service, downtime, mileage, group performance and efficiency. |
| `gold/telemetry` and `gold/diagnostics` | Per vehicle-day samples and late counts, and per day, code and severity counts when the stream table exists. |
| `gold/quality` | Per successful batch attempt and rule. Detailed results including blocked attempts and stream checks live in PostgreSQL. |

The date-bounded tables write Parquet data plus a Delta transaction log. Exact day predicates protect unrelated partitions. Batch output repartitions by day with at most one shuffle partition per configured core. Incoming event merges coalesce their small inputs. Event tables stay unpartitioned to avoid a directory for each device or sparse daily micro-batch. They accumulate files and the key lookup grows. Production maintenance would need compaction, retention rules and coordinated vacuum scheduling with the oldest stream reader.

## Streaming example

```mermaid
flowchart LR
  A[Kafka offsets] --> B[Bronze append]
  B --> C[Validate current epoch]
  C --> D[Silver insert-only merge]
  D --> E{Age at publication}
  E -->|Within ten minutes| W[Watermark and five-minute windows]
  E -->|Older| H[Daily history only]
  D --> H
  W --> P[Upsert current counts in PostgreSQL]
```

The callback validates the same Kafka frame it archived. The next query reads Silver changes. Arrival age is Kafka CreateTime minus event time. The watermark also uses the maximum event time seen by the second query, which can discard older records after progress. Daily refresh includes all valid events for the requested event dates. Rerun a prior date after a late import. The live chart and a daily fact therefore have different completeness boundaries.

## Contract changes

Additive unknown JSON attributes remain in Bronze but are not projected automatically. Update `schemas/contracts.json`, required/optional rules, downstream SQL and fixtures together. For changes to physical types, write a new Delta prefix, backfill it and compare keys and totals. Give incompatible stateful plans fresh versioned checkpoint paths and a distinct raw transaction ID. A new checkpoint alone can skip or repeat historical epochs.

## Airflow orchestration

```mermaid
flowchart LR
  A[Daily UTC interval] --> L[land]
  L --> M[validate_manifest] --> S[validate_and_publish]
  S --> V[reconcile]
  V --> D[dbt_build] --> P[export_parquet]
```

The DAG uses two retries with a 30-second delay, one active run and a 45-minute task timeout. Date-aware tasks pass the same interval. The export takes a complete snapshot of the published group-day mart. A manual DAG test at midnight uses the preceding day. Use the [backfill DAG](platform-extensions.md) for an existing Bronze interval. Use generate, batch and dbt for a new historical range. The stream can run during these tasks because it owns different Delta paths.
