# ── Kinesis Data Stream (1 provisioned shard, 24h retention) ──
resource "aws_kinesis_stream" "events" {
  name             = "${var.project_name}-stream"
  shard_count      = var.shard_count
  retention_period = 24

  tags = {
    Project = var.project_name
    Phase   = "streaming"
  }
}

# ── SQS Dead Letter Queue for invalid/corrupt streaming events (14-day retention) ──
resource "aws_sqs_queue" "dlq" {
  name                      = "${var.project_name}-stream-dlq"
  message_retention_seconds = 1209600

  tags = {
    Project = var.project_name
    Phase   = "streaming"
  }
}

# ── DynamoDB Table for Alert Deduplication (pay-per-request, 7-day TTL) ──
resource "aws_dynamodb_table" "alert_dedupe" {
  name         = "${var.project_name}-alert-dedupe"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "dedupe_key"

  attribute {
    name = "dedupe_key"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  tags = {
    Project = var.project_name
    Phase   = "streaming"
  }
}

# ── IAM Role for Lambda 2 (stream_alerts) ──
resource "aws_iam_role" "stream_lambda_role" {
  name = "${var.project_name}-stream-lambda-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "stream_lambda_policy" {
  name = "${var.project_name}-stream-lambda-access"
  role = aws_iam_role.stream_lambda_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "kinesis:GetRecords",
          "kinesis:GetShardIterator",
          "kinesis:DescribeStream",
          "kinesis:DescribeStreamSummary",
          "kinesis:ListShards",
          "kinesis:ListStreams"
        ]
        Resource = aws_kinesis_stream.events.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${var.bucket_arn}/gold/station_thresholds.json"
      },
      {
        Effect   = "Allow"
        Action   = ["sns:Publish"]
        Resource = var.sns_topic_arn
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = aws_sqs_queue.dlq.arn
      },
      {
        Effect = "Allow"
        Action = [
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:UpdateItem"
        ]
        Resource = aws_dynamodb_table.alert_dedupe.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

# ── Lambda 2: Kinesis -> Validation/DLQ -> Freshness -> Dedupe -> SNS Digest ──
data "archive_file" "stream_alerts_zip" {
  type        = "zip"
  source_dir  = var.source_dir
  output_path = var.output_zip_path
}

resource "aws_lambda_function" "stream_alerts" {
  filename         = data.archive_file.stream_alerts_zip.output_path
  source_code_hash = data.archive_file.stream_alerts_zip.output_base64sha256
  function_name    = "${var.project_name}-stream-alerts"
  role             = aws_iam_role.stream_lambda_role.arn
  handler          = "app.lambda_handler"
  runtime          = "python3.12"
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      S3_BUCKET            = var.bucket_name
      THRESHOLDS_KEY       = "gold/station_thresholds.json"
      SNS_TOPIC_ARN        = var.sns_topic_arn
      DLQ_URL              = aws_sqs_queue.dlq.id
      DEDUPE_TABLE         = aws_dynamodb_table.alert_dedupe.name
      ALERT_MIN_LEVEL      = var.alert_min_level
      SKIP_FRESHNESS_CHECK = var.skip_freshness_check ? "true" : "false"
      FRESHNESS_HOURS      = tostring(var.freshness_hours)
      DEDUPE_TTL_DAYS      = tostring(var.dedupe_ttl_days)
    }
  }
}

resource "aws_lambda_event_source_mapping" "kinesis_to_alerts" {
  event_source_arn                   = aws_kinesis_stream.events.arn
  function_name                      = aws_lambda_function.stream_alerts.arn
  starting_position                  = "LATEST"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 5
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 2

  depends_on = [aws_iam_role_policy.stream_lambda_policy]
}

# ── IAM Role for Kinesis Firehose -> S3 bronze/stream/ ──
resource "aws_iam_role" "firehose_role" {
  name = "${var.project_name}-firehose-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "firehose.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "firehose_policy" {
  name = "${var.project_name}-firehose-access"
  role = aws_iam_role.firehose_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "kinesis:DescribeStream",
          "kinesis:GetShardIterator",
          "kinesis:GetRecords",
          "kinesis:ListShards"
        ]
        Resource = aws_kinesis_stream.events.arn
      },
      {
        Effect = "Allow"
        Action = [
          "s3:AbortMultipartUpload",
          "s3:GetBucketLocation",
          "s3:GetObject",
          "s3:ListBucket",
          "s3:ListBucketMultipartUploads",
          "s3:PutObject"
        ]
        Resource = [var.bucket_arn, "${var.bucket_arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

# ── Kinesis Data Firehose -> S3 bronze/stream/dt=YYYY-MM-DD/ (JSONL) ──
resource "aws_kinesis_firehose_delivery_stream" "to_bronze" {
  name        = "${var.project_name}-stream-to-bronze"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.events.arn
    role_arn           = aws_iam_role.firehose_role.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose_role.arn
    bucket_arn          = var.bucket_arn
    prefix              = "bronze/stream/dt=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "bronze/stream_errors/dt=!{timestamp:yyyy-MM-dd}/!{firehose:error-output-type}/"
    buffering_interval  = 60
    buffering_size      = 1
    compression_format  = "UNCOMPRESSED"

    processing_configuration {
      enabled = true

      processors {
        type = "AppendDelimiterToRecord"
        parameters {
          parameter_name  = "Delimiter"
          parameter_value = "\\n"
        }
      }
    }
  }

  tags = {
    Project = var.project_name
    Phase   = "streaming"
  }

  depends_on = [aws_iam_role_policy.firehose_policy]
}
