resource "aws_s3_bucket" "data_lake" {
  bucket        = var.bucket_name
  force_destroy = true

  tags = {
    Project = var.project_name
  }
}

resource "aws_s3_bucket_public_access_block" "data_lake" {
  bucket                  = aws_s3_bucket.data_lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_notification" "eventbridge" {
  bucket      = aws_s3_bucket.data_lake.id
  eventbridge = true
}

# Upload station lookup CSV automatically so AWS runs require zero manual uploads.
resource "aws_s3_object" "stations_lookup" {
  bucket = aws_s3_bucket.data_lake.id
  key    = "bronze/lookup/stations.csv"
  source = var.stations_csv_path
  etag   = filemd5(var.stations_csv_path)
}

# Auto-expire raw streaming files after 90 days once Batch reconciles them into Silver/Gold.
resource "aws_s3_bucket_lifecycle_configuration" "stream_retention" {
  bucket = aws_s3_bucket.data_lake.id

  rule {
    id     = "expire-raw-stream-after-90-days"
    status = "Enabled"

    filter {
      prefix = "bronze/stream/"
    }

    expiration {
      days = 90
    }
  }
}
