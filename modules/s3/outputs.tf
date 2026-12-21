output "bucket_id" {
  value = aws_s3_bucket.data_lake.id
}

output "bucket_arn" {
  value = aws_s3_bucket.data_lake.arn
}

output "bucket_name" {
  value = aws_s3_bucket.data_lake.bucket
}
