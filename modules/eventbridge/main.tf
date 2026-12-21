# Daily scheduled trigger (paused by default during initial setup/demo).
resource "aws_cloudwatch_event_rule" "schedule" {
  name                = var.rule_name
  description         = "Run Flood Risk batch pipeline daily"
  schedule_expression = var.schedule
  state               = var.enable_schedule ? "ENABLED" : "DISABLED"
}

resource "aws_cloudwatch_event_target" "sfn" {
  rule     = aws_cloudwatch_event_rule.schedule.name
  arn      = var.target_arn
  role_arn = var.role_arn
  input    = jsonencode({ skip_ingest = false, days_back = 3 })
}

# External failure safety net: alert SNS if Step Functions fails/times out/aborts.
resource "aws_cloudwatch_event_rule" "sfn_failure" {
  name        = "${var.rule_name}-failure-alert"
  description = "Alert SNS when the Step Functions batch pipeline fails, times out, or aborts"

  event_pattern = jsonencode({
    source      = ["aws.states"]
    detail-type = ["Step Functions Execution Status Change"]
    detail = {
      stateMachineArn = [var.target_arn]
      status          = ["FAILED", "TIMED_OUT", "ABORTED"]
    }
  })
}

resource "aws_cloudwatch_event_target" "failure_sns" {
  rule = aws_cloudwatch_event_rule.sfn_failure.name
  arn  = var.sns_topic_arn
}
