# Fleet Intelligence v1.3 | Serverless trip analytics

**Verification scope** — The PySpark transformation ran locally with MinIO and Spark SQL. Terraform tests used a mock AWS provider. The Python tests validated AWS request shapes against botocore and supplied simulated responses. No cloud resources were provisioned or execution costs measured.

## Data path

```mermaid
flowchart LR
  R[14 synthetic gzip files] --> S[(S3 raw)]
  S --> J[EMR Serverless Spark]
  J --> P[(S3 curated Parquet)]
  J --> L[(S3 job logs)]
  G[Glue Data Catalog] --> A[Athena workgroup]
  P --> A
  A --> V[Compare daily totals]
  R --> B[Python reference] --> V
  A --> Q[(S3 query results)]
```

[Terraform](../infra/aws/emr.tf) extends the existing S3 bucket, Glue database and Athena workgroup with a Spark application, an execution role and a second external table. The original PostgreSQL mart publisher stays available. This independent path starts at the bundled synthetic trip records and works without PostgreSQL. Glue supplies the catalog. EMR runs the transformation.

Each run generates a fresh 32-character ID. The [orchestrator](../cloud/pipeline.py) checks caller identity, bucket ownership, partition projection and workgroup settings before sending files.

| Prefix inside the configured bucket | Contents |
|---|---|
| `emr/code/<run>/` | Self-contained [PySpark entry point](../cloud/job.py) |
| `emr/raw/<run>/` | Fourteen JSON Lines gzip files containing synthetic trip and vehicle IDs |
| `emr/curated/<run>/` | One aggregate per UTC day in Parquet |
| `emr/logs/<run>/` | EMR job logs |
| `results/` | Athena workgroup outputs |

The job rejects invalid IDs, duplicates, missing timestamps, nonpositive distances, negative or missing idle durations and empty inputs. It refuses to overwrite a previous output. Distances use integer hundredths of a mile after decimal parsing. The source contract assumes two decimal places. The [reference implementation](../cloud/sample.py) independently accumulates count, mileage and idle minutes from the original files. The runner compares all daily rows in date order. The result reader expects one page for the 14-day sample.

Glue table `fleet_portfolio.emr_trip_day` uses injected partition projection. The partition value selects one run folder. Use a single run ID in the equality filter, such as the value printed by the launcher. No crawler is required. The table contains run history. Consumers should use the ID of a reconciled run. A failed reconciliation leaves that run's objects in place for inspection.

## Local development

With Docker running, execute from the repository root.

```bash
python scripts/fleet.py up
python scripts/fleet.py cloud-local
docker compose run --rm --no-deps spark python -m pytest -p no:cacheprovider -q tests/integration/test_cloud_job.py
python -m pip install -r requirements-dev.txt
python -m pytest -q tests/unit/test_cloud.py
```

The local launcher writes unique objects under `fleet/emr/` in MinIO, reads the Parquet with Spark SQL and supplies the run ID as a temporary view column. Local runs retain their raw and curated prefixes. The [recorded result](../benchmarks/cloud-local.json) contains 14 days, 1,266 trips, 222,978.63 miles and 42,554 idle minutes. The test checks the Parquet schema and a timestamp crossing a UTC date boundary. This exercise cannot validate AWS IAM, EMR startup, regional capacity or Athena's projection behavior.

Terraform 1.12.2 and the locked AWS provider 5.100.0 support credential-free checks with network access for installation.

```bash
terraform -chdir=infra/aws init -backend=false -lockfile=readonly
terraform -chdir=infra/aws fmt -check
terraform -chdir=infra/aws validate
terraform -chdir=infra/aws test
```

## Optional AWS execution

**Only proceed with an authorized account and an approved spending limit.** The following commands provision billable infrastructure or submit work. They are outside the automated tests. The examples assume Bash, a host Terraform installation and a Python 3.11 virtual environment with requirements-dev.txt installed.

1. Choose a dedicated account or sandbox with the fixed Glue database and workgroup name `fleet_portfolio` available. Check [EMR Serverless release availability](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/release-version-790.html) in the target region. Set a budget alert in advance.
2. Use a short-lived AWS profile through AWS_PROFILE. Set AWS_DEFAULT_REGION, FLEET_AWS_BUCKET (globally unique) and FLEET_ACCOUNT_ID (the expected 12-digit account). Keep credentials, plan files and state private. Protect local state or configure an appropriate remote backend before collaborating.
3. Review the infrastructure plan. It includes the earlier group-day export resources and the new EMR role. Provisioning needs permission to manage those resources and create the service-linked role if missing. The execution role trusts the application in the deploying account. It can read the emr prefix and write output and logs. It can delete only under curated for Spark commit operations.
4. For submission use a principal with access to Terraform outputs, S3 bucket metadata and code/raw uploads, Glue metadata, Athena queries and results, EMR job submission, status and cancellation, and iam:PassRole restricted to the generated EMR role. Athena also needs read access to curated objects. Check Lake Formation grants if it governs this database.

```bash
terraform -chdir=infra/aws init -lockfile=readonly
terraform -chdir=infra/aws plan -var="region=$AWS_DEFAULT_REGION" -var="bucket=$FLEET_AWS_BUCKET" -out=fleet.tfplan
terraform -chdir=infra/aws apply fleet.tfplan
python scripts/fleet.py cloud-aws --execute --account "$FLEET_ACCOUNT_ID"
```

The launcher reads `terraform output -json pipeline`. It uploads only the job script and sample inputs, starts EMR, waits for success, then submits Athena SQL. The EMR job has a 15-minute execution timeout. The client requests cancellation after 20 minutes for EMR or two minutes for Athena. The application allows at most 4 vCPU, 16 GB memory and 80 GB disk with two-minute idle auto-stop and no preinitialized capacity. The existing Athena workgroup enforces a 100 MiB scan cutoff per query. These controls do not cap the total bill. See [Spark job configuration](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-spark.html).

## Recovery and retirement

Retain the run, job and query IDs printed during execution. If the driver disconnects, check actual service state before resubmitting. A client timeout only requests cancellation. A network failure or interrupted process can leave work running. Inspect execution-role trust, logs and permissions before retrying. Each new invocation uses a fresh ID and can incur new charges.

After finishing, verify no jobs are running, review and remove only owned objects including logs and query results, and review a Terraform destroy plan with the same region and bucket variables. The shared bucket refuses forced deletion. Preserve any prior aggregate exports and required evidence before clearing resources.
