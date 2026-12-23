output "stream_name" {
  value = aws_kinesis_stream.events.name
}

output "stream_arn" {
  value = aws_kinesis_stream.events.arn
}

output "firehose_name" {
  value = aws_kinesis_firehose_delivery_stream.to_bronze.name
}

output "dlq_url" {
  value = aws_sqs_queue.dlq.id
}

output "dlq_arn" {
  value = aws_sqs_queue.dlq.arn
}

output "alert_dedupe_table" {
  value = aws_dynamodb_table.alert_dedupe.name
}

output "stream_alerts_lambda" {
  value = aws_lambda_function.stream_alerts.function_name
}
