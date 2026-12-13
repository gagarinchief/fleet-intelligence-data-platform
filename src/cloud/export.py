"""Publish one complete, aggregate-only Parquet snapshot. Local MinIO by default."""

import argparse
import io
import json
import os
import time

import boto3

from src.warehouse.db import connect

KEY = "mart/fleet_group_day/current.parquet"
WAREHOUSE = "fleet_portfolio"
SQL = """select day,fleet_group,vehicles,trips::bigint,miles::float8,gallons::float8,
    utilization::float8,mpg::float8,compliance::float8,service_cost::float8,downtime_per_vehicle::float8
    from analytics.fleet_group_day order by day,fleet_group"""
QUERY = "SELECT count(*),sum(trips) FROM fleet_group_day"


def snapshot():
    import pyarrow as pa
    import pyarrow.parquet as pq

    with connect() as db:
        cursor = db.execute(SQL)
        rows = cursor.fetchall()
        if not rows:
            raise ValueError("Empty dbt mart. Run a batch and dbt first.")
        fields = [c.name for c in cursor.description]
    types = [pa.date32(), pa.string(), pa.int64(), pa.int64()] + [pa.float64()] * 7
    table = pa.Table.from_arrays(
        [
            pa.array(column, type=kind)
            for column, kind in zip(zip(*rows, strict=True), types, strict=True)
        ],
        names=fields,
    )
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue(), (len(rows), sum(r[3] for r in rows))


def athena(client, bucket, timeout=120):
    group = client.get_work_group(WorkGroup=WAREHOUSE)["WorkGroup"]["Configuration"]
    if (
        not group.get("EnforceWorkGroupConfiguration")
        or group.get("BytesScannedCutoffPerQuery", float("inf")) > 104857600
        or group["ResultConfiguration"]["OutputLocation"] != f"s3://{bucket}/results/"
    ):
        raise ValueError("Unexpected Athena workgroup controls")
    request = client.start_query_execution(
        QueryString=QUERY, QueryExecutionContext={"Database": WAREHOUSE}, WorkGroup=WAREHOUSE
    )
    qid = request["QueryExecutionId"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            result = client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"][1]["Data"]
            return tuple(int(col["VarCharValue"]) for col in result)
        if status["State"] in ("CANCELLED", "FAILED"):
            raise RuntimeError(status.get("StateChangeReason", status["State"]))
        time.sleep(1)
    client.stop_query_execution(QueryExecutionId=qid)
    raise TimeoutError(qid)


def publish(aws=False):
    import pyarrow.parquet as pq

    data, expected = snapshot()
    if aws:
        bucket = os.environ["FLEET_AWS_BUCKET"]
        region = os.environ["AWS_DEFAULT_REGION"]
        store = boto3.client("s3", region_name=region)
    else:
        bucket = "fleet"
        store = boto3.client(
            "s3",
            region_name="us-east-1",
            endpoint_url="http://minio:9000",
            aws_access_key_id=os.environ["MINIO_ROOT_USER"],
            aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        )
    store.put_object(
        Bucket=bucket, Key=KEY, Body=data, ContentType="application/vnd.apache.parquet"
    )
    if aws:
        actual = athena(boto3.client("athena", region_name=region), bucket)
    else:
        stored = store.get_object(Bucket=bucket, Key=KEY)["Body"].read()
        table = pq.read_table(io.BytesIO(stored))
        actual = (table.num_rows, sum(table["trips"].to_pylist()))
    if actual != expected:
        raise ValueError(f"Export mismatch: {actual} vs {expected}")
    print(
        json.dumps(
            {
                "target": "AWS" if aws else "MinIO",
                "rows": actual[0],
                "trips": actual[1],
                "bytes": len(data),
            }
        )
    )
    return actual


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--aws", action="store_true")
    publish(p.parse_args().aws)
