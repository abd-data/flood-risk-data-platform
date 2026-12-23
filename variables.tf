variable "region" {
  description = "AWS region"
  type        = string
  default     = "eu-west-2"
}

variable "sso_profile" {
  description = "AWS SSO profile name"
  type        = string
}

variable "bucket_name" {
  description = "S3 data lake bucket name (must be globally unique)"
  type        = string
}

variable "project_name" {
  description = "Project name prefix for AWS resources"
  type        = string
}

variable "notification_email" {
  description = "Email address for SNS pipeline alerts"
  type        = string
}

variable "schedule" {
  description = "EventBridge schedule expression for daily batch runs"
  type        = string
  default     = "cron(0 2 * * ? *)"
}

variable "enable_schedule" {
  description = "Enable or pause the daily EventBridge schedule"
  type        = bool
  default     = false
}

variable "glue_worker_type" {
  description = "AWS Glue worker type"
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of AWS Glue workers per job"
  type        = number
  default     = 2
}

variable "request_delay_sec" {
  description = "Delay between Open-Meteo requests in Lambda 1"
  type        = string
  default     = "1.5"
}

# ── Phase 2 Streaming Controls ──
variable "enable_streaming" {
  description = "Deploy Kinesis stream, Firehose, Lambda 2, SQS DLQ, and DynamoDB dedupe table"
  type        = bool
  default     = false
}

variable "alert_min_level" {
  description = "Minimum alert level for SNS digest email (Warning for p95+, Extreme for p99+)"
  type        = string
  default     = "Warning"
}

variable "skip_freshness_check" {
  description = "Set true only for historical demo replays (e.g., 2026-08-26); set false in production"
  type        = bool
  default     = true
}
