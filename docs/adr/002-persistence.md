# ADR 002 · Use two publication boundaries

Accepted. A Delta log supplies replayable raw and typed snapshots over Parquet. PostgreSQL offers indexed, relational dashboard queries, SCD2 joins and a transactional replacement of affected facts. Airflow and the dashboard use SQL without starting a JVM per request.

Plain Parquet would need a separate commit and conflict protocol. A lake-only query engine could avoid some duplicated storage but would add serving infrastructure. The trade-off is no single atomic commit across layers. Replay scope must be explicit, and the dashboard reads PostgreSQL as the final serving authority.
