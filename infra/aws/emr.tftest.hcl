mock_provider "aws" {}
variables {
  bucket = "fleet-isolated-test"
}
run "bounded_compute" {
  command = plan
  assert {
    condition     = aws_emrserverless_application.trips.maximum_capacity[0].cpu == "4 vCPU" && aws_emrserverless_application.trips.auto_stop_configuration[0].idle_timeout_minutes == 2 && aws_emrserverless_application.trips.auto_stop_configuration[0].enabled
    error_message = "Compute limits changed."
  }
}
run "run_isolation" {
  command = plan
  assert {
    condition     = aws_glue_catalog_table.trips.parameters["storage.location.template"] == "s3://fleet-isolated-test/emr/curated/$${run_id}/" && aws_glue_catalog_table.trips.parameters["projection.run_id.type"] == "injected" && length(aws_glue_catalog_table.trips.storage_descriptor[0].columns) == 4
    error_message = "A run must read exactly its own Parquet prefix."
  }
}
