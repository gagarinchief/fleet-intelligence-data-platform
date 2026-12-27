# Architecture and ownership

Fleet Intelligence models an independent operator with several fleet groups. A manager can ask which vehicles worked, what fuel economy they achieved and how much scheduled service they missed. An engineer can follow a number back to the date partition, its validation results and a raw payload.

```mermaid
flowchart LR
  P[Python producer] --> K[Kafka KRaft]
  K --> I[Spark ingest query]
  I --> B[(Delta Bronze events)]
  I --> V[Shared validation rules]
  V --> E[(Delta Silver events)]
  E --> W[Spark window query]
  W --> DB[(PostgreSQL)]
  A[Airflow] --> L[Landing generator]
  L --> M[(MinIO gzip JSON)]
  M --> D[Spark daily job]
  D --> R[(Delta Bronze batch)]
  R --> V
  V --> S[(Delta Silver batch)]
  S --> G[Daily Gold transforms]
  E --> G
  G --> H[(Delta Gold)]
  H --> DB
  S --> DB
  E --> DB
  V --> Q[Operational tables and quarantine]
  Q --> DB
  DB --> UI[Streamlit and Plotly]
  DB --> MART[dbt models] --> UI
  MART --> X[Parquet snapshot]
  O[Orders WAL] --> C[Debezium and Kafka]
  C --> AV[Schema Registry and Avro] --> DB
  DB --> EXP[Metrics exporter] --> PROM[Prometheus] --> GF[Grafana]
```

Every Delta path lives inside the MinIO fleet bucket. The dashboard reads committed SQL tables. It never imports sample files or generates business results. Kafka carries two Spark input streams and optional work order changes. The [operator guide](platform-extensions.md) describes the additional paths. Nightly master, reference, service and trip records use a different ingestion path because they represent complete daily snapshots. The reference domain for live validation comes from the same fleet size and ID algorithm as vehicle generation.

| Owner | Boundary | Failure consequence |
|---|---|---|
| Producer | Generates keyed events and observes delivery callbacks | Unsent messages are reported. Generated events have no upstream durable outbox. |
| Kafka | Three partitions per telemetry or diagnostic topic, one per work order topic, one broker, one replica, 48-hour retention target | A lost Kafka disk can remove unreplayed input. |
| Streaming driver | Owns event tables and two independent checkpoint trees | A restart resumes available offsets and aggregation state. |
| Airflow LocalExecutor | Schedules bounded windows and retries task failures | A failed DAG leaves event ingestion independent. |
| Batch driver | Owns daily Delta writes, dimensions and transactional fact replacement | Successful SQL transaction is the serving boundary. |
| PostgreSQL | Separate fleet and Airflow databases, plus operational history | New drivers require a working connection. |
| Dashboard | Filters, computes ratios of totals and renders measured activity | Reload after recovery. No fallback metrics. |

Spark defaults to local mode. The [optional Standalone profile](distributed-spark.md) runs batch work on separate executor containers and records events for History Server. This keeps the live topology small while exercising the Kafka connector, Hadoop S3A, Delta transactions and the actual Spark engine. The scheduler uses the same image to avoid a privileged Docker socket. A failed health check is observable through Compose. It does not by itself restart a running container.

## Serverless trip processing

The [v1.3 data path](aws-pipeline.md) reads synthetic trips from S3, computes daily aggregates in EMR Serverless, registers the projected dataset through Terraform and queries it through Athena. It operates independently of the local warehouse.

## Scale-out path

Start with the recorded workload and inspect Kafka partition distribution, file counts, skew, state size and PostgreSQL copy time. Add replicated brokers, a multi-node Spark runtime, a durable shared checkpoint store and coordinated Delta writers as separate changes. Replace whole-history identity scans with partition-pruned lookups or a maintained key index. Stage parallel warehouse extracts before a single publication transaction. Measure changes with identical input manifests, late records and correctness checks. None of those distributed capabilities is part of the local test results.
