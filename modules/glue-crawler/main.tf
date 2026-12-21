resource "aws_glue_catalog_database" "this" {
  name = var.database_name
}

# Started and polled directly by Step Functions (no Glue Trigger).
resource "aws_glue_crawler" "this" {
  name          = var.crawler_name
  role          = var.role_arn
  database_name = aws_glue_catalog_database.this.name
  table_prefix  = var.table_prefix

  s3_target {
    path = var.s3_path
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}
