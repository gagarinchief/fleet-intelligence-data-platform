mock_provider "aws" {}
variables {
  bucket = "fleet-isolated-test"
}
run "guardrails" {
  command = plan
  assert {
    condition     = aws_s3_bucket_public_access_block.fleet.block_public_policy && aws_s3_bucket_public_access_block.fleet.restrict_public_buckets && !aws_s3_bucket.fleet.force_destroy
    error_message = "The export must remain private and non-empty buckets protected."
  }
  assert {
    condition     = aws_athena_workgroup.fleet.configuration[0].bytes_scanned_cutoff_per_query == 104857600 && aws_athena_workgroup.fleet.configuration[0].enforce_workgroup_configuration
    error_message = "Athena scan limit missing."
  }
  assert {
    condition     = length(aws_glue_catalog_table.daily.storage_descriptor[0].columns) == 11 && aws_glue_catalog_table.daily.storage_descriptor[0].location == "s3://fleet-isolated-test/mart/fleet_group_day/"
    error_message = "Published schema or prefix mismatch."
  }
}
run "reject_bad_bucket" {
  command = plan
  variables { bucket = "NOT_VALID" }
  expect_failures = [var.bucket]
}
