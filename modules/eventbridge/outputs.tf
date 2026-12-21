output "rule_arn" {
  value = aws_cloudwatch_event_rule.schedule.arn
}

output "failure_rule_arn" {
  value = aws_cloudwatch_event_rule.sfn_failure.arn
}
