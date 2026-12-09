# Optional Kinesis Data Stream — video default source. enable_kinesis defaults to false.

resource "aws_kinesis_stream" "events" {
  count            = var.enable_kinesis ? 1 : 0
  name             = "${local.name}-events"
  retention_period = 24
  shard_count      = var.kinesis_stream_mode == "PROVISIONED" ? var.kinesis_shard_count : null
  stream_mode_details {
    stream_mode = var.kinesis_stream_mode
  }
  tags = local.tags
}
