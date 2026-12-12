# Engineering decisions

Three accepted records describe the main design boundaries.

- [ADR 001](adr/001-two-clocks.md) separates a checkpointed continuous stream from Airflow's logical intervals.
- [ADR 002](adr/002-persistence.md) combines Delta history with a transactional SQL serving layer.
- [ADR 003](adr/003-quality.md) keeps failed payloads and distinguishes row rejection from a failed publication.

A local Spark driver is an intentional cost and portability trade-off. The MinIO build uses a pinned source revision after prebuilt endpoints proved unavailable. PostgreSQL stores the Airflow metadata and fleet warehouse in different databases to keep local dependencies manageable. Separate instances and least-privilege roles would be appropriate outside this isolated environment.

## Architecture review checklist

Before adding a field, update the explicit schema, optional fields, status and unit definitions and backward-read tests. Before changing partitions or keys, examine backfill cost, uniqueness checks and checkpoint compatibility. Before changing a KPI, recompute it from fact tables and test at least two groups with different denominators. Before changing a guarantee, reproduce the relevant failure and keep the result with the delivery report.
