terraform {
  required_version = "= 1.12.2"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "5.100.0"
    }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}
variable "bucket" {
  type        = string
  description = "Globally unique private bucket owned by this deployment."
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,61}[a-z0-9]$", var.bucket))
    error_message = "Use 4 to 63 lowercase letters, digits or hyphens."
  }
}
provider "aws" {
  region = var.region
}
resource "aws_s3_bucket" "fleet" {
  bucket        = var.bucket
  force_destroy = false
}
resource "aws_s3_bucket_public_access_block" "fleet" {
  bucket                  = aws_s3_bucket.fleet.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "fleet" {
  bucket = aws_s3_bucket.fleet.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
resource "aws_athena_workgroup" "fleet" {
  name = "fleet_portfolio"
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 104857600
    result_configuration {
      output_location = "s3://${var.bucket}/results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
resource "aws_glue_catalog_database" "fleet" {
  name = "fleet_portfolio"
}
resource "aws_glue_catalog_table" "daily" {
  name          = "fleet_group_day"
  database_name = aws_glue_catalog_database.fleet.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { classification = "parquet", EXTERNAL = "TRUE" }
  storage_descriptor {
    location      = "s3://${var.bucket}/mart/fleet_group_day/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    dynamic "columns" {
      for_each = [
        ["day", "date"], ["fleet_group", "string"], ["vehicles", "bigint"], ["trips", "bigint"],
        ["miles", "double"], ["gallons", "double"], ["utilization", "double"], ["mpg", "double"],
        ["compliance", "double"], ["service_cost", "double"], ["downtime_per_vehicle", "double"]
      ]
      content {
        name = columns.value[0]
        type = columns.value[1]
      }
    }
  }
}
output "bucket" {
  value = aws_s3_bucket.fleet.bucket
}
output "region" {
  value = var.region
}
