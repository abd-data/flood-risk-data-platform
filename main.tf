# ── S3 Data Lake + Lookup Seed ──
module "s3" {
  source            = "./modules/s3"
  bucket_name       = var.bucket_name
  project_name      = var.project_name
  stations_csv_path = "${path.root}/data/csv/stations.csv"
}

# ── SNS Notifications ──
module "sns" {
  source     = "./modules/sns"
  email      = var.notification_email
  topic_name = "${var.project_name}-alerts"
}

# ── IAM Roles (least privilege) ──
module "iam" {
  source        = "./modules/iam"
  project_name  = var.project_name
  bucket_arn    = module.s3.bucket_arn
  sns_topic_arn = module.sns.topic_arn
}

# ── Lambda 1 (Batch API Ingestion directly into S3 bronze/batch/) ──
module "lambda_batch_ingest" {
  source          = "./modules/lambda"
  function_name   = "${var.project_name}-batch-ingest"
  source_dir      = "${path.root}/lambdas/batch_ingest"
  output_zip_path = "${path.root}/.build/batch_ingest.zip"
  role_arn        = module.iam.lambda_role_arn
  timeout         = 600
  memory_size     = 256
  environment_vars = {
    S3_BUCKET         = module.s3.bucket_name
    STATIONS_KEY      = "bronze/lookup/stations.csv"
    REQUEST_DELAY_SEC = var.request_delay_sec
  }
}

# ── Glue 4.0 PySpark ETL Jobs ──
module "bronze_to_silver" {
  source            = "./modules/glue-job"
  job_name          = "${var.project_name}-bronze-to-silver"
  script_path       = "${path.root}/glue/glue_bronze_to_silver.py"
  script_filename   = "glue_bronze_to_silver.py"
  role_arn          = module.iam.glue_role_arn
  bucket_name       = module.s3.bucket_name
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  extra_arguments = {
    "--DQ_MAX_REJECT_RATIO" = "0.20"
  }
}

module "silver_to_gold" {
  source            = "./modules/glue-job"
  job_name          = "${var.project_name}-silver-to-gold"
  script_path       = "${path.root}/glue/glue_silver_to_gold.py"
  script_filename   = "glue_silver_to_gold.py"
  role_arn          = module.iam.glue_role_arn
  bucket_name       = module.s3.bucket_name
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
}

# ── Glue Data Catalog + Crawler (started/polled by Step Functions, no Glue Trigger) ──
module "gold_crawler" {
  source        = "./modules/glue-crawler"
  crawler_name  = "${var.project_name}-gold-crawler"
  database_name = "${replace(var.project_name, "-", "_")}_db"
  s3_path       = "s3://${module.s3.bucket_name}/gold/"
  table_prefix  = "gold_"
  role_arn      = module.iam.glue_role_arn
}

# ── Step Functions Orchestrator (12-state hardened ASL) ──
module "step_functions" {
  source             = "./modules/step-functions"
  state_machine_name = "${var.project_name}-batch-orchestrator"
  role_arn           = module.iam.sfn_role_arn
  asl_template_path  = "${path.root}/stepfunctions/batch_pipeline.asl.json"
  lambda_name        = module.lambda_batch_ingest.function_name
  silver_job_name    = module.bronze_to_silver.job_name
  gold_job_name      = module.silver_to_gold.job_name
  crawler_name       = module.gold_crawler.crawler_name
  sns_topic_arn      = module.sns.topic_arn
}

# ── EventBridge Schedule + Step Functions Failure Safety Net ──
module "eventbridge" {
  source          = "./modules/eventbridge"
  rule_name       = "${var.project_name}-daily-batch"
  schedule        = var.schedule
  enable_schedule = var.enable_schedule
  target_arn      = module.step_functions.state_machine_arn
  role_arn        = module.iam.eventbridge_role_arn
  sns_topic_arn   = module.sns.topic_arn
}

# ── Phase 2 Streaming: Kinesis + Firehose (bronze/stream/) + Lambda 2 + DynamoDB Dedupe + SQS DLQ ──
module "kinesis" {
  count                = var.enable_streaming ? 1 : 0
  source               = "./modules/kinesis"
  project_name         = var.project_name
  bucket_name          = module.s3.bucket_name
  bucket_arn           = module.s3.bucket_arn
  sns_topic_arn        = module.sns.topic_arn
  source_dir           = "${path.root}/lambdas/stream_alerts"
  output_zip_path      = "${path.root}/.build/stream_alerts.zip"
  alert_min_level      = var.alert_min_level
  skip_freshness_check = var.skip_freshness_check
}
