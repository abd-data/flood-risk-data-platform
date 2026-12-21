resource "aws_sfn_state_machine" "this" {
  name     = var.state_machine_name
  role_arn = var.role_arn

  definition = templatefile(var.asl_template_path, {
    lambda_name     = var.lambda_name
    silver_job_name = var.silver_job_name
    gold_job_name   = var.gold_job_name
    crawler_name    = var.crawler_name
    sns_topic_arn   = var.sns_topic_arn
  })
}
