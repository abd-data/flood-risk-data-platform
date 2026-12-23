variable "project_name" {
  type = string
}

variable "bucket_name" {
  type = string
}

variable "bucket_arn" {
  type = string
}

variable "sns_topic_arn" {
  type = string
}

variable "source_dir" {
  type = string
}

variable "output_zip_path" {
  type = string
}

variable "shard_count" {
  type    = number
  default = 1
}

variable "alert_min_level" {
  description = "Minimum risk level for SNS digest email alerts (Warning for p95+, Extreme for p99+)"
  type        = string
  default     = "Warning"
}

variable "skip_freshness_check" {
  description = "Set true only for historical demo replays (e.g., 2026-08-26); set false in production"
  type        = bool
  default     = true
}

variable "freshness_hours" {
  description = "Maximum event age (hours) eligible to trigger SNS alerts when freshness check is enabled"
  type        = number
  default     = 48
}

variable "dedupe_ttl_days" {
  description = "DynamoDB TTL (days) for alert deduplication items"
  type        = number
  default     = 7
}
