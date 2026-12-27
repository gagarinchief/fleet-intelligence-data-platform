"""Explicit AWS execution from a previously applied Terraform deployment."""

import argparse
import json
import subprocess
import time
from pathlib import Path
from uuid import uuid4

import boto3

from cloud.sample import query, sample, verify

DATABASE = "fleet_portfolio"


def wait_for(status, success, failures, cancel, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state, reason = status()
        if state == success:
            return
        if state in failures:
            raise RuntimeError(f"{state}: {reason}")
        time.sleep(5)
    cancel()
    raise TimeoutError("Cancellation requested. Verify terminal state in AWS.")


def compute(emr, cfg, run, prefix):
    app = cfg["application"]
    submit = {
        "entryPoint": f"{prefix}/code/{run}/job.py",
        "entryPointArguments": [f"{prefix}/raw/{run}/", f"{prefix}/curated/{run}/"],
        "sparkSubmitParameters": (
            "--conf spark.dynamicAllocation.enabled=false --conf spark.executor.instances=2 "
            "--conf spark.executor.cores=1 --conf spark.driver.cores=1 "
            "--conf spark.driver.memory=2g --conf spark.executor.memory=2g "
            "--conf spark.sql.shuffle.partitions=4"
        ),
    }
    job = emr.start_job_run(
        applicationId=app,
        executionRoleArn=cfg["role"],
        clientToken=run,
        name="fleet-" + run,
        executionTimeoutMinutes=15,
        jobDriver={"sparkSubmit": submit},
        configurationOverrides={
            "monitoringConfiguration": {
                "s3MonitoringConfiguration": {"logUri": f"{prefix}/logs/{run}/"}
            }
        },
    )["jobRunId"]
    print(f"EMR job {job}", flush=True)
    ids = dict(applicationId=app, jobRunId=job)

    def status():
        data = emr.get_job_run(**ids)["jobRun"]
        return data["state"], data.get("stateDetails", "")

    wait_for(status, "SUCCESS", {"FAILED", "CANCELLED"}, lambda: emr.cancel_job_run(**ids), 1200)
    return job


def read_results(athena, run):
    qid = athena.start_query_execution(
        QueryString=query(run),
        QueryExecutionContext={"Database": DATABASE},
        WorkGroup=DATABASE,
        ClientRequestToken=run,
    )["QueryExecutionId"]
    print(f"Athena query {qid}", flush=True)

    def status():
        data = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        return data["State"], data.get("StateChangeReason", "")

    wait_for(
        status,
        "SUCCEEDED",
        {"FAILED", "CANCELLED"},
        lambda: athena.stop_query_execution(QueryExecutionId=qid),
        120,
    )
    page = athena.get_query_results(QueryExecutionId=qid)
    if page.get("NextToken"):
        raise ValueError("Unexpected result size for 14 days")
    rows = []
    for row in page["ResultSet"]["Rows"][1:]:
        day, *values = [c["VarCharValue"] for c in row["Data"]]
        rows.append([day, *map(int, values)])
    return qid, rows


def execute(session, cfg, account):
    if (
        account != cfg["account"]
        or session.client("sts").get_caller_identity()["Account"] != account
    ):
        raise ValueError("AWS account mismatch")
    bucket = cfg["bucket"]
    prefix = f"s3://{bucket}/emr"
    s3 = session.client("s3")
    s3.head_bucket(Bucket=bucket, ExpectedBucketOwner=account)
    table = session.client("glue").get_table(DatabaseName=DATABASE, Name="emr_trip_day")["Table"]
    params = table["Parameters"]
    if (
        params.get("storage.location.template") != prefix + "/curated/${run_id}/"
        or params.get("projection.enabled") != "true"
        or params.get("projection.run_id.type") != "injected"
    ):
        raise ValueError("Unexpected Glue partition projection")
    athena = session.client("athena")
    group = athena.get_work_group(WorkGroup=DATABASE)["WorkGroup"]["Configuration"]
    if (
        not group.get("EnforceWorkGroupConfiguration")
        or group.get("BytesScannedCutoffPerQuery", float("inf")) > 104857600
        or group["ResultConfiguration"]["OutputLocation"] != f"s3://{bucket}/results/"
    ):
        raise ValueError("Unexpected Athena workgroup controls")
    files, expected = sample()
    run = uuid4().hex
    print(f"Fleet run {run}", flush=True)

    def upload(path, key):
        s3.put_object(
            Bucket=bucket,
            ExpectedBucketOwner=account,
            Key="emr/" + key,
            Body=path.read_bytes(),
            ServerSideEncryption="AES256",
        )

    upload(Path("cloud/job.py"), f"code/{run}/job.py")
    for path in files:
        upload(path, f"raw/{run}/{path.parent.name}.json.gz")
    job = compute(session.client("emr-serverless"), cfg, run, prefix)
    qid, rows = read_results(athena, run)
    return {"run": run, "job": job, "query": qid, **verify(expected, rows)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", required=True, action="store_true")
    parser.add_argument("--account", required=True)
    args = parser.parse_args()
    cfg = json.loads(
        subprocess.check_output(["terraform", "-chdir=infra/aws", "output", "-json", "pipeline"])
    )
    report = execute(boto3.Session(region_name=cfg["region"]), cfg, args.account)
    print(json.dumps(report))


if __name__ == "__main__":
    main()
