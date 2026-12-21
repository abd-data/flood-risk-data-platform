output "s3_bucket" {
  description = "S3 data lake bucket name"
  value       = module.s3.bucket_name
}

output "batch_ingest_lambda" {
  description = "Lambda 1 batch ingestion function name"
  value       = module.lambda_batch_ingest.function_name
}

output "bronze_to_silver_job" {
  description = "Glue Bronze-to-Silver PySpark job name"
  value       = module.bronze_to_silver.job_name
}

output "silver_to_gold_job" {
  description = "Glue Silver-to-Gold PySpark job name"
  value       = module.silver_to_gold.job_name
}

output "glue_database" {
  description = "Glue Data Catalog database name for Athena/QuickSight"
  value       = module.gold_crawler.database_name
}

output "crawler_name" {
  description = "Glue Gold crawler name"
  value       = module.gold_crawler.crawler_name
}

output "state_machine_arn" {
  description = "Step Functions batch orchestrator ARN"
  value       = module.step_functions.state_machine_arn
}

output "sns_topic_arn" {
  description = "SNS alert topic ARN"
  value       = module.sns.topic_arn
}
