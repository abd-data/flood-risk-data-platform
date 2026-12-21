variable "rule_name" {
  type = string
}

variable "schedule" {
  type    = string
  default = "cron(0 2 * * ? *)"
}

variable "enable_schedule" {
  type    = bool
  default = false
}

variable "target_arn" {
  type = string
}

variable "role_arn" {
  type = string
}

variable "sns_topic_arn" {
  type = string
}
