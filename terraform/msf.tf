# Optional Amazon Managed Service for Apache Flink application. Default off.

resource "aws_cloudwatch_log_group" "msf" {
  count             = var.enable_msf ? 1 : 0
  name              = "/aws/kinesis-analytics/${local.name}"
  retention_in_days = 14
  tags              = local.tags
}

resource "aws_cloudwatch_log_stream" "msf" {
  count          = var.enable_msf ? 1 : 0
  name           = "${local.name}-kinesis-analytics-log-stream"
  log_group_name = aws_cloudwatch_log_group.msf[0].name
}

resource "aws_kinesisanalyticsv2_application" "flink" {
  count                  = var.enable_msf ? 1 : 0
  name                   = "${local.name}-flink"
  runtime_environment    = var.flink_runtime # FLINK-1_18 on MSF
  service_execution_role = aws_iam_role.msf.arn
  tags                   = local.tags

  application_configuration {
    application_code_configuration {
      code_content {
        s3_content_location {
          bucket_arn = aws_s3_bucket.data.arn
          file_key   = var.flink_jar_key
        }
      }
      code_content_type = "ZIPFILE"
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type = "DEFAULT"
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "INFO"
        metrics_level      = "APPLICATION"
      }
      parallelism_configuration {
        auto_scaling_enabled = true
        configuration_type   = "CUSTOM"
        parallelism          = var.msf_parallelism
        parallelism_per_kpu  = 1
      }
    }

    environment_properties {
      property_group {
        property_group_id = "ConsumerConfigProperties"
        property_map = {
          "aws.region"                          = var.aws_region
          "flink.stream.initpos"                = "LATEST"
          "flink.shard.getrecords.intervalmillis" = "1000"
          "input.stream.name"                   = var.enable_kinesis ? aws_kinesis_stream.events[0].name : "msf-events"
        }
      }
      property_group {
        property_group_id = "SinkConfigProperties"
        property_map = {
          "s3.bucket"    = aws_s3_bucket.data.bucket
          "s3.prefix"    = "lake/aggregates/"
          "output.path"  = "s3://${aws_s3_bucket.data.bucket}/lake/aggregates/"
        }
      }
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.msf[0].arn
  }
}
