variable "project_name" {
  type        = string
  description = "Name prefix for AWS resources"
  default     = "amazon-msf"
}

variable "environment" {
  type        = string
  default     = "dev"
}

variable "aws_region" {
  type        = string
  default     = "us-east-1"
}

variable "bucket_name" {
  type        = string
  description = "Optional S3 bucket name. Leave empty to generate a unique name."
  default     = ""
}

variable "enable_kinesis" {
  type        = bool
  description = "Create a Kinesis Data Stream (video source). Default off."
  default     = false
}

variable "kinesis_stream_mode" {
  type        = string
  description = "ON_DEMAND or PROVISIONED"
  default     = "ON_DEMAND"
}

variable "kinesis_shard_count" {
  type        = number
  description = "Used only when kinesis_stream_mode is PROVISIONED"
  default     = 1
}

variable "enable_msk" {
  type        = bool
  description = "Create a small MSK provisioned cluster. Default off (EC2 charges)."
  default     = false
}

variable "msk_broker_nodes" {
  type        = number
  default     = 2
}

variable "msk_instance_type" {
  type        = string
  default     = "kafka.t3.small"
}

variable "subnet_ids" {
  type        = list(string)
  description = "Subnets for MSK / OpenSearch. Required when those flags are true."
  default     = []
}

variable "vpc_id" {
  type        = string
  default     = ""
}

variable "enable_msf" {
  type        = bool
  description = "Create the Managed Flink application. Default off."
  default     = false
}

variable "flink_runtime" {
  type        = string
  default     = "FLINK-1_18"
}

variable "flink_jar_key" {
  type        = string
  description = "S3 key of the shaded JAR uploaded after mvn package"
  default     = "artifacts/streaming-job.jar"
}

variable "msf_parallelism" {
  type        = number
  default     = 1
}

variable "enable_opensearch" {
  type        = bool
  description = "Create a small OpenSearch domain (Elasticsearch sink on AWS). Default off."
  default     = false
}

variable "opensearch_instance_type" {
  type        = string
  default     = "t3.small.search"
}

variable "tags" {
  type    = map(string)
  default = {}
}
