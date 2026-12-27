# Operating the extended platform

Run `python scripts/fleet.py up` and `python scripts/fleet.py sample` from the repository root before using these examples. An existing installation needs `up` again to rebuild the job image, apply migration 004 and add missing local credentials. The new services run on demand. The default commands keep all warehouse data in the local Compose project.

## Analytical serving

```mermaid
flowchart LR
  A[Airflow daily or backfill] --> W[(PostgreSQL facts)]
  W --> B[dbt build]
  B --> M[(analytics schema)]
  M --> D[Streamlit]
  M --> E[Aggregate Parquet export]
  E --> L[(MinIO)]
  E -. explicit publication .-> S[(S3)]
  S --> T[Athena via Glue]
  W --> P[Metrics exporter]
  K[Kafka end offsets] --> P
  P --> R[Prometheus] --> G[Grafana]
```

```bash
python scripts/fleet.py dbt
python scripts/fleet.py dbt 2026-01-05 2026-01-12
python scripts/fleet.py dbt --action freshness
python scripts/fleet.py dbt --action docs
python scripts/fleet.py export
```

The [dbt project](../analytics/dbt_project.yml) uses a separate interpreter inside the Spark image. Its first build reads all published dates. Subsequent bounded builds delete and repopulate the selected interval inside the incremental model's transaction. This handles a fleet group disappearing after a correction. Running without dates refreshes the entire mart. Run a full build after a standalone `batch` or a sequence of partial loads before auditing totals.

| Relation | Meaning |
|---|---|
| `analytics.fleet_group_day` | One row per operating day and effective group, including idle vehicles. Ratios with zero denominators are null. |
| `analytics.service_priorities` | Vehicles with missed preventive jobs or more than eight downtime hours over the 30 days ending at the latest mart date. |
| `analytics.fleet_cost_30d` | Historical group costs, utilization and vehicle-days over a 30-day calendar range. |
| `analytics.vehicle_reliability` | Repair frequency proxies and downtime rank per vehicle. |
| `analytics.quality_by_run` | Ratio of passed checks at each run, weighted by evaluation count. |
| `analytics.observed_assignments` | Snapshot of current assignments observed during dbt builds. Warehouse SCD2 retains the business-effective dates. |

Thirty dbt tests cover keys, values, denominators, service costs, trips and mileage. The [v1.2 guide](analytics-recovery.md) covers the analytical graph and failure tests. A failed test blocks downstream tasks. Already committed model updates and upstream Delta and PostgreSQL writes remain visible. Freshness uses the latest run end time, with warning and error thresholds at 26 and 48 hours. Use the independent successful-batch alert to detect repeated failures. The catalog command writes `index.html`, `catalog.json` and `manifest.json` under `fleet/metadata/dbt/` in MinIO.

## Scheduling and replay

```bash
python scripts/fleet.py airflow
python scripts/fleet.py dag 2026-01-15
python scripts/fleet.py backfill 2026-01-20
python scripts/fleet.py audit 2026-01-21
```

These commands exercise Airflow's local DAG test executor. The date is a logical execution date. The daily test above processes January 14 UTC. Use the [Airflow UI](http://localhost:18080) to unpause schedules or supply replay parameters.

- `fleet_daily` runs daily. It lands files, checks the manifest, runs Spark, verifies SQL, builds and tests dbt, then exports all published group-days to local Parquet.
- `fleet_backfill` is manual. Its `start` and exclusive `end` default to January 5 and 19, 2026. It reads existing Bronze, reconciles and rebuilds the affected mart interval. Run `export` to refresh the snapshot after a replay.
- `fleet_quality_audit` checks source freshness and five warehouse invariants every six hours at minute 15 UTC. Both branches must succeed before publishing the dbt catalog.

Each DAG allows one active run with two retries per task. The Spark writer lock protects concurrent batch writers. Schedule maintenance away from daily publication to avoid races between independent dbt transactions and exports.

## Work order change capture

```mermaid
flowchart LR
  O[(Orders PostgreSQL)] -->|pgoutput| C[Debezium Connect]
  C --> J[ops.public.work_orders]
  J --> N[Normalize changes]
  N -->|schema ID and Avro| A[fleet.work-orders.avro]
  SR[Schema Registry] --> N
  SR --> X[Decode with writer schema]
  A --> X --> H[(work_order_change)]
  H --> V[current_work_orders] --> UI[Streamlit]
```

```bash
python scripts/fleet.py cdc-demo
docker compose exec -T postgres psql -U fleet -d fleet -c "select order_id,change_kind,status,lsn,schema_id from work_order_change order by source_offset desc limit 8"
```

`cdc` starts the source, connector, registry and worker without writing sample orders. `cdc-demo` waits for replication, inserts, updates and deletes a unique transient order, leaves a second order open and checks both SQL projections. The source uses replica identity FULL for delete images. CDC runs independently from telemetry and the historical maintenance facts.

The worker registers the [Avro contract](../schemas/work_order.avsc) with BACKWARD_TRANSITIVE compatibility. It prefixes each binary record with a zero byte and a four-byte network-order schema ID. Each topic has one partition. The consumer commits each input offset after broker confirmation or SQL commit. A restart can produce another Avro copy. SQL suppresses repeated source partition and offset pairs. The current view ranks changes by WAL position and offset before excluding deletions. Recreating source topics or the source database requires coordinated reinitialization of this identity history. Retention and replication slots need monitoring if capture is paused for long periods.

## Monitoring and lineage

```bash
python scripts/fleet.py metrics
python scripts/fleet.py lineage
```

Open [Grafana](http://localhost:13000/d/fleet-health/fleet) with `admin` and `GRAFANA_PASSWORD` from the private local .env. [Prometheus](http://localhost:19090/targets) scrapes PostgreSQL observations and Kafka offsets through the exporter. [Four rules](../monitoring/alerts.yml) check exporter availability, batch age, observed backlog and validation pass ratio. Alerts remain local. See [operations](observability.md) for interpretation and limitations.

The OpenLineage SDK serializes START, COMPLETE and FAIL events for batch runs and streaming ingestion epochs into `lineage_event`. The launcher prints newline-delimited JSON. The UUID corresponds to the warehouse run ID with hyphens added. Successful events describe the written datasets. A new owner marks interrupted runs failed. This covers dataset-level lineage for those two paths. The dbt catalog records separate model dependencies. No remote collector is required.

## Optional AWS publication

The shared Terraform root also provisions an EMR Serverless application, its role and a projected Glue table. See [v1.3 trip processing](aws-pipeline.md) before applying. This section describes the separate aggregate-only publisher.

The default export writes a single Snappy Parquet snapshot to `fleet/mart/fleet_group_day/current.parquet` in MinIO, reads it back and reconciles row and trip totals. The entire group-level snapshot must fit in the driver's memory. The AWS path publishes the same aggregate fields. It excludes vehicle identifiers, raw events and quarantine payloads.

[Terraform](../infra/aws/main.tf) pins Terraform 1.12.2 and AWS provider 5.100.0. The following validation uses a mock provider and downloads dependencies without provisioning resources.

```bash
terraform -chdir=infra/aws init -backend=false -lockfile=readonly
terraform -chdir=infra/aws validate
terraform -chdir=infra/aws test
```

**Real AWS use can incur charges.** Only proceed in an authorized account. Supply short-lived credentials through `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` in the process environment. Set `AWS_DEFAULT_REGION` and a globally unique `FLEET_AWS_BUCKET`. In Bash, review the plan before applying it.

```bash
terraform -chdir=infra/aws plan -var="region=$AWS_DEFAULT_REGION" -var="bucket=$FLEET_AWS_BUCKET" -out=fleet.tfplan
terraform -chdir=infra/aws apply fleet.tfplan
python scripts/fleet.py aws --publish
```

The infrastructure includes a private encrypted bucket, a Glue external table and an enforced `fleet_portfolio` Athena workgroup with a 100 MiB per-query scan cutoff. Reserve the table prefix exclusively for the current snapshot. The publisher replaces that object, checks workgroup settings, queries row and trip totals and fails on mismatch. A failed query does not roll back the upload. A scan cutoff is per query and does not limit total spend. Protect state and plan files. Review and clear only owned data and result objects before retiring these resources. Terraform refuses to force-delete a populated bucket. Local evidence covers mock plans, Athena client tests and a MinIO round trip. Live AWS permissions, billing and query execution remain unverified.

## Optional Kubernetes workloads

Run `up` first to build the local base image. The [Kustomize configuration](../infra/k8s/kustomization.yaml) defines a two-replica Streamlit Deployment, an internal ClusterIP Service and a six-hourly dbt test CronJob. These workloads use an existing PostgreSQL warehouse with populated analytics models.

```bash
docker build --target dashboard -t fleet-dashboard:1.0.0 -f infra/k8s/Dockerfile .
docker build --target dbt -t fleet-dbt:1.0.0 -f infra/k8s/Dockerfile .
python scripts/validate_k8s.py
```

Validation requires Docker, kubectl and network access to schemas. It renders and checks all three resources against Kubernetes 1.31. Before deployment, load both images onto the target nodes or configure registry references in Kustomize. Create the `fleet-intelligence` namespace and provision a `fleet-reader` Secret through the operator's secret manager. It must provide `PGHOST`, `PGDATABASE`, `PGUSER` and `PGPASSWORD` for a reachable PostgreSQL service on port 5432, with schema usage and read access on the required public and analytics relations. Keep credentials outside Git. Verify the selected cluster context before applying.

```bash
kubectl diff -k infra/k8s
kubectl apply -k infra/k8s
kubectl -n fleet-intelligence rollout status deployment/fleet-dashboard
kubectl -n fleet-intelligence port-forward service/fleet-dashboard 8501:8501
```

### Verify the workloads

In a disposable namespace with populated analytics models, start one test Job from the CronJob template. Use a unique Job name on subsequent runs.

```bash
kubectl -n fleet-intelligence get endpoints fleet-dashboard
kubectl -n fleet-intelligence exec deployment/fleet-dashboard -- python -c "from urllib.request import urlopen; print(urlopen('http://fleet-dashboard:8501/_stcore/health',timeout=10).read())"
kubectl -n fleet-intelligence create job --from=cronjob/fleet-mart-tests verify-dbt
kubectl -n fleet-intelligence wait --for=condition=complete job/verify-dbt --timeout=120s
kubectl -n fleet-intelligence logs job/verify-dbt
```

The local smoke test used kind 0.26.0, Kubernetes 1.32.0 and an isolated PostgreSQL copy with read-only application credentials. Both non-root replicas passed AppTest with 18 metrics and a working group filter. The Service returned HTTP 200 from another Pod. A Job created from the CronJob template passed all 11 dbt tests. The test did not wait for a scheduled tick. The temporary cluster was removed.

The initial ClientIP affinity setting prevented kube-proxy from programming Service routes on this WSL2 kernel because the iptables recent extension was unavailable. The base Service uses the default routing policy. Verify Service connectivity as well as Pod health. Long-lived sessions use a WebSocket. A reconnect can select a different replica. Use tested ingress affinity if session continuity across reconnects is required. Kafka, Airflow and persistent data services remain external dependencies.
