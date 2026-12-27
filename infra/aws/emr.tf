data "aws_caller_identity" "current" {}

resource "aws_emrserverless_application" "trips" {
  name          = "fleet-trips"
  release_label = "emr-7.9.0"
  type          = "SPARK"

  auto_start_configuration {
    enabled = true
  }
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 2
  }
  maximum_capacity {
    cpu    = "4 vCPU"
    memory = "16 GB"
    disk   = "80 GB"
  }
}

resource "aws_iam_role" "trips" {
  name_prefix = "fleet-emr-"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "emr-serverless.amazonaws.com" }
      Condition = {
        StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id }
        ArnEquals    = { "aws:SourceArn" = aws_emrserverless_application.trips.arn }
      }
    }]
  })
}

resource "aws_iam_role_policy" "trips" {
  role = aws_iam_role.trips.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = aws_s3_bucket.fleet.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${aws_s3_bucket.fleet.arn}/emr/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = ["${aws_s3_bucket.fleet.arn}/emr/curated/*", "${aws_s3_bucket.fleet.arn}/emr/logs/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:DeleteObject"]
        Resource = ["${aws_s3_bucket.fleet.arn}/emr/curated/*"]
      }
    ]
  })
}

resource "aws_glue_catalog_table" "trips" {
  database_name = aws_glue_catalog_database.fleet.name
  name          = "emr_trip_day"
  table_type    = "EXTERNAL_TABLE"
  parameters = {
    classification              = "parquet"
    EXTERNAL                    = "TRUE"
    "projection.enabled"        = "true"
    "projection.run_id.type"    = "injected"
    "storage.location.template" = "s3://${var.bucket}/emr/curated/$${run_id}/"
  }
  partition_keys {
    name = "run_id"
    type = "string"
  }
  storage_descriptor {
    location      = "s3://${var.bucket}/emr/curated/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    dynamic "columns" {
      for_each = [["trip_day", "date"], ["trips", "bigint"], ["distance_hundredths", "bigint"], ["idle_minutes", "bigint"]]
      content {
        name = columns.value[0]
        type = columns.value[1]
      }
    }
  }
}

output "pipeline" {
  value = {
    bucket      = var.bucket
    region      = var.region
    account     = data.aws_caller_identity.current.account_id
    application = aws_emrserverless_application.trips.id
    role        = aws_iam_role.trips.arn
  }
}
