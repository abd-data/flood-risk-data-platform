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

output "kinesis_stream_name" {
  description = "Kinesis Data Stream name (when enable_streaming = true)"
  value       = var.enable_streaming ? module.kinesis[0].stream_name : null
}

output "firehose_name" {
  description = "Kinesis Firehose delivery stream name (when enable_streaming = true)"
  value       = var.enable_streaming ? module.kinesis[0].firehose_name : null
}

output "stream_dlq_url" {
  description = "SQS Dead Letter Queue URL for invalid streaming events"
  value       = var.enable_streaming ? module.kinesis[0].dlq_url : null
}

output "alert_dedupe_table" {
  description = "DynamoDB table name for alert deduplication"
  value       = var.enable_streaming ? module.kinesis[0].alert_dedupe_table : null
}

output "stream_alerts_lambda" {
  description = "Lambda 2 stream_alerts function name"
  value       = var.enable_streaming ? module.kinesis[0].stream_alerts_lambda : null
}
