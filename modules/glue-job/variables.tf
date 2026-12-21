variable "job_name" {
  type = string
}

variable "script_path" {
  type = string
}

variable "script_filename" {
  type = string
}

variable "role_arn" {
  type = string
}

variable "bucket_name" {
  type = string
}

variable "worker_type" {
  type    = string
  default = "G.1X"
}

variable "number_of_workers" {
  type    = number
  default = 2
}

variable "timeout" {
  type    = number
  default = 10
}

variable "extra_arguments" {
  type    = map(string)
  default = {}
}
