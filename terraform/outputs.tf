output "s3_bucket" {
  value       = aws_s3_bucket.data.id
  description = "Lake + artifact bucket"
}

output "artifacts_uri" {
  value = "s3://${aws_s3_bucket.data.id}/artifacts/"
}

output "lake_uri" {
  value = "s3://${aws_s3_bucket.data.id}/lake/"
}

output "msf_role_arn" {
  value = aws_iam_role.msf.arn
}

output "kinesis_stream_name" {
  value       = try(aws_kinesis_stream.events[0].name, null)
  description = "Null unless enable_kinesis is true"
}

output "msk_bootstrap_brokers" {
  value       = try(aws_msk_cluster.events[0].bootstrap_brokers, null)
  description = "Null unless enable_msk is true"
}

output "msf_application_name" {
  value       = try(aws_kinesisanalyticsv2_application.flink[0].name, null)
  description = "Null unless enable_msf is true"
}

output "opensearch_endpoint" {
  value       = try(aws_opensearch_domain.search[0].endpoint, null)
  description = "Null unless enable_opensearch is true"
}
