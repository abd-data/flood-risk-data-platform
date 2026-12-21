variable "function_name" {
  type = string
}

variable "source_dir" {
  type = string
}

variable "output_zip_path" {
  type = string
}

variable "role_arn" {
  type = string
}

variable "handler" {
  type    = string
  default = "app.lambda_handler"
}

variable "runtime" {
  type    = string
  default = "python3.12"
}

variable "timeout" {
  type    = number
  default = 60
}

variable "memory_size" {
  type    = number
  default = 256
}

variable "environment_vars" {
  type    = map(string)
  default = {}
}
