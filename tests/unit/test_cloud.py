from unittest.mock import Mock

import pytest
from botocore.session import get_session
from botocore.validate import validate_parameters

from cloud.pipeline import execute, wait_for
from cloud.sample import query, sample, verify

ACCOUNT = "123456789012"
CONFIG = {
    "bucket": "fleet-test",
    "account": ACCOUNT,
    "application": "00f1eetjob",
    "role": f"arn:aws:iam::{ACCOUNT}:role/fleet-test",
}


@pytest.fixture
def services():
    clients = {name: Mock() for name in ("sts", "s3", "glue", "emr-serverless", "athena")}
    clients["sts"].get_caller_identity.return_value = {"Account": ACCOUNT}
    clients["glue"].get_table.return_value = {
        "Table": {
            "Parameters": {
                "storage.location.template": "s3://fleet-test/emr/curated/${run_id}/",
                "projection.enabled": "true",
                "projection.run_id.type": "injected",
            }
        }
    }
    emr = clients["emr-serverless"]
    emr.start_job_run.return_value = {"jobRunId": "job1"}
    emr.get_job_run.return_value = {"jobRun": {"state": "SUCCESS"}}
    athena = clients["athena"]
    athena.get_work_group.return_value = {
        "WorkGroup": {
            "Configuration": {
                "EnforceWorkGroupConfiguration": True,
                "BytesScannedCutoffPerQuery": 104857600,
                "ResultConfiguration": {"OutputLocation": "s3://fleet-test/results/"},
            }
        }
    }
    athena.start_query_execution.return_value = {"QueryExecutionId": "query1"}
    athena.get_query_execution.return_value = {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}
    athena.get_query_results.return_value = {
        "ResultSet": {
            "Rows": [{}]
            + [{"Data": [{"VarCharValue": str(col)} for col in row]} for row in sample()[1]]
        }
    }
    return clients


def invoke(services):
    session = Mock()
    session.client.side_effect = services.__getitem__
    return execute(session, CONFIG, ACCOUNT)


def test_api_shapes_and_daily_totals(services):
    result = invoke(services)
    assert (
        result["days"],
        result["trips"],
        result["distance_hundredths"],
        result["idle_minutes"],
    ) == (14, 1266, 22297863, 42554)
    models = get_session()
    for service, client in services.items():
        model = models.get_service_model(service)
        for method, _, params in client.method_calls:
            api = "".join(word.title() for word in method.split("_"))
            validate_parameters(params, model.operation_model(api).input_shape)
    run = result["run"]
    keys = [call.kwargs["Key"] for call in services["s3"].put_object.call_args_list]
    assert len(set(keys)) == 15 and all(run in key for key in keys)
    submit = services["emr-serverless"].start_job_run.call_args.kwargs
    assert submit["executionTimeoutMinutes"] == 15
    assert submit["jobDriver"]["sparkSubmit"]["entryPointArguments"] == [
        f"s3://fleet-test/emr/{folder}/{run}/" for folder in ("raw", "curated")
    ]
    assert services["athena"].start_query_execution.call_args.kwargs["QueryString"] == query(run)


@pytest.mark.parametrize("bad", ["owner", "limit", "catalog"])
def test_preflight_blocks_uploads(services, bad):
    if bad == "owner":
        services["sts"].get_caller_identity.return_value = {"Account": "000000000000"}
    elif bad == "limit":
        services["athena"].get_work_group.return_value["WorkGroup"]["Configuration"].pop(
            "BytesScannedCutoffPerQuery"
        )
    else:
        services["glue"].get_table.return_value["Table"]["Parameters"].clear()
    with pytest.raises(ValueError):
        invoke(services)
    services["s3"].put_object.assert_not_called()
    services["emr-serverless"].start_job_run.assert_not_called()


def test_failed_job_blocks_athena(services):
    services["emr-serverless"].get_job_run.return_value = {
        "jobRun": {"state": "FAILED", "stateDetails": "Bad input"}
    }
    with pytest.raises(RuntimeError, match="Bad input"):
        invoke(services)
    services["athena"].start_query_execution.assert_not_called()


def test_timeout_and_reconciliation():
    cancel = Mock()
    with pytest.raises(TimeoutError):
        wait_for(Mock(), "SUCCESS", {"FAILED"}, cancel, 0)
    cancel.assert_called_once()
    with pytest.raises(ValueError):
        query("' or true")
    with pytest.raises(ValueError):
        verify([["day1", 5], ["day2", 6]], [["day1", 6], ["day2", 5]])
