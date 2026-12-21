variable "crawler_name" {
  type = string
}

variable "database_name" {
  type = string
}

variable "s3_path" {
  type = string
}

variable "role_arn" {
  type = string
}

variable "table_prefix" {
  type    = string
  default = ""
}
