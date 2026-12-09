locals {
  name = "${var.project_name}-${var.environment}"
  tags = merge(
    {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
    },
    var.tags,
  )
  prefixes = [
    "artifacts/",
    "checkpoints/",
    "lake/",
    "lake/raw/",
    "lake/raw/clickstream/",
    "lake/raw/iot/",
    "lake/aggregates/",
    "search/",
    "postgres/",
    "delta/",
    "druid/",
    "logs/",
  ]
}

resource "random_id" "bucket_suffix" {
  count       = var.bucket_name == "" ? 1 : 0
  byte_length = 4
}

resource "aws_s3_bucket" "data" {
  bucket = var.bucket_name != "" ? var.bucket_name : "${local.name}-${random_id.bucket_suffix[0].hex}"
  tags   = local.tags
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_object" "prefixes" {
  for_each = toset(local.prefixes)
  bucket   = aws_s3_bucket.data.id
  key      = each.value
  content  = ""
}

# --- IAM: Managed Flink execution role (always created; used when enable_msf) ---

data "aws_iam_policy_document" "msf_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kinesisanalytics.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "msf" {
  name               = "${local.name}-msf"
  assume_role_policy = data.aws_iam_policy_document.msf_assume.json
  tags               = local.tags
}

data "aws_iam_policy_document" "msf" {
  statement {
    sid = "S3Lake"
    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
    ]
    resources = [aws_s3_bucket.data.arn]
  }
  statement {
    sid = "S3Objects"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.data.arn}/*"]
  }
  statement {
    sid = "Logs"
    actions = [
      "logs:DescribeLogGroups",
      "logs:DescribeLogStreams",
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["*"]
  }
  dynamic "statement" {
    for_each = var.enable_kinesis ? [1] : []
    content {
      sid = "Kinesis"
      actions = [
        "kinesis:DescribeStream",
        "kinesis:DescribeStreamSummary",
        "kinesis:GetRecords",
        "kinesis:GetShardIterator",
        "kinesis:ListShards",
        "kinesis:ListStreams",
        "kinesis:SubscribeToShard",
        "kinesis:RegisterStreamConsumer",
        "kinesis:DeregisterStreamConsumer",
        "kinesis:DescribeStreamConsumer",
        "kinesis:PutRecord",
        "kinesis:PutRecords",
      ]
      resources = [aws_kinesis_stream.events[0].arn]
    }
  }
  dynamic "statement" {
    for_each = var.enable_opensearch ? [1] : []
    content {
      sid = "OpenSearch"
      actions = [
        "es:ESHttpGet",
        "es:ESHttpPut",
        "es:ESHttpPost",
        "es:ESHttpHead",
        "es:DescribeDomain",
        "es:DescribeElasticsearchDomain",
      ]
      resources = [
        aws_opensearch_domain.search[0].arn,
        "${aws_opensearch_domain.search[0].arn}/*",
      ]
    }
  }
}

resource "aws_iam_role_policy" "msf" {
  name   = "${local.name}-msf"
  role   = aws_iam_role.msf.id
  policy = data.aws_iam_policy_document.msf.json
}
