resource "aws_s3_object" "etl_script" {
  bucket = var.bucket_name
  key    = "scripts/${var.script_filename}"
  source = var.script_path
  etag   = filemd5(var.script_path)
}

resource "aws_glue_job" "this" {
  name              = var.job_name
  role_arn          = var.role_arn
  glue_version      = "4.0"
  worker_type       = var.worker_type
  number_of_workers = var.number_of_workers
  timeout           = var.timeout

  command {
    name            = "glueetl"
    script_location = "s3://${var.bucket_name}/scripts/${var.script_filename}"
    python_version  = "3"
  }

  default_arguments = merge(
    {
      "--BUCKET_NAME"                      = var.bucket_name
      "--job-language"                     = "python"
      "--enable-metrics"                   = "true"
      "--enable-continuous-cloudwatch-log" = "true"
      "--TempDir"                          = "s3://${var.bucket_name}/tmp/glue/"
    },
    var.extra_arguments
  )

  depends_on = [aws_s3_object.etl_script]
}
