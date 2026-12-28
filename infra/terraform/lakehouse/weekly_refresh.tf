data "aws_iam_policy_document" "ai_orchestration_weekly_refresh" {
  count = var.ai_orchestration_enabled && var.ai_orchestration_weekly_refresh_enabled ? 1 : 0
  statement {
    actions   = ["s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${local.data_bucket_name}"]
  }
  statement {
    actions   = ["lambda:InvokeFunction"]
    resources = ["arn:aws:lambda:eu-west-2:${data.aws_caller_identity.current.account_id}:function:energy-market-elexon-ingest"]
  }
  statement {
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:BatchStopJobRun"]
    resources = ["arn:aws:glue:eu-west-2:${data.aws_caller_identity.current.account_id}:job/energy-market-etl-raw-to-parquet"]
  }
  statement {
    actions   = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition", "glue:CreatePartition"]
    resources = ["arn:aws:glue:eu-west-2:${data.aws_caller_identity.current.account_id}:catalog", "arn:aws:glue:eu-west-2:${data.aws_caller_identity.current.account_id}:database/energy_market_lake", "arn:aws:glue:eu-west-2:${data.aws_caller_identity.current.account_id}:table/energy_market_lake/curated_dataset_electricity_e4e5001aa3d13e5189281de35cbc1cb9"]
  }
  statement {
    actions   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution"]
    resources = ["arn:aws:athena:eu-west-2:${data.aws_caller_identity.current.account_id}:workgroup/energy-market-workgroup"]
  }
}
resource "aws_iam_role_policy" "ai_orchestration_weekly_refresh" {
  count  = var.ai_orchestration_enabled && var.ai_orchestration_weekly_refresh_enabled ? 1 : 0
  name   = "${var.project_prefix}-ai-orchestration-weekly-refresh"
  role   = aws_iam_role.ai_orchestration_lambda[0].id
  policy = data.aws_iam_policy_document.ai_orchestration_weekly_refresh[0].json
}
