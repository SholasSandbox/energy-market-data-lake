check "entsoe_credentials" {
  assert {
    condition     = length(compact([for zone in split(",", var.entsoe_zones) : trimspace(zone)])) == 0 || nonsensitive(trimspace(var.entsoe_token) != "")
    error_message = "ENTSO-E zones are configured without a token. Supply TF_VAR_entsoe_token securely or set entsoe_zones to an empty string to disable ingestion."
  }
}

data "archive_file" "ingest_lambda" {
  type        = "zip"
  source_file = "${path.module}/../../../lambda/ingest_elexon.py"
  output_path = "${path.module}/.terraform/build/ingest_elexon.zip"
}

resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${var.lambda_function_name}"
  retention_in_days = var.lambda_log_retention_days
  tags              = local.common_tags
}

resource "aws_lambda_function" "ingest" {
  function_name    = var.lambda_function_name
  role             = aws_iam_role.lambda.arn
  runtime          = "python3.11"
  handler          = "ingest_elexon.lambda_handler"
  filename         = data.archive_file.ingest_lambda.output_path
  source_code_hash = data.archive_file.ingest_lambda.output_base64sha256
  timeout          = var.lambda_timeout_seconds
  memory_size      = var.lambda_memory_size
  tags             = local.common_tags

  environment {
    variables = {
      BACKFILL_DAYS             = tostring(var.backfill_days)
      ELEXON_BASE_URL           = var.elexon_base_url
      ENTSOE_BASE_URL           = var.entsoe_base_url
      ENTSOE_TOKEN              = var.entsoe_token
      ENTSOE_ZONES              = var.entsoe_zones
      ENTSOG_BASE_URL           = var.entsog_base_url
      ENTSOG_DEMAND_INDICATOR   = var.entsog_demand_indicator
      ENTSOG_FLOW_INDICATOR     = var.entsog_flow_indicator
      ENTSOG_INCLUDE_EXEMPTIONS = tostring(var.entsog_include_exemptions)
      ENTSOG_LIMIT              = tostring(var.entsog_limit)
      ENTSOG_PERIOD_TYPE        = var.entsog_period_type
      ENTSOG_POINT_DIRECTIONS   = var.entsog_point_directions
      ENTSOG_TIMEZONE           = var.entsog_timezone
      HTTP_TIMEOUT_SECONDS      = tostring(var.http_timeout_seconds)
      S3_BUCKET                 = local.data_bucket_name
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda,
    aws_iam_role_policy.lambda_s3,
    aws_iam_role_policy_attachment.lambda_basic_execution,
  ]
}

resource "aws_cloudwatch_event_rule" "daily_ingestion" {
  name                = "${var.project_prefix}-daily-ingestion"
  description         = "Daily energy market ingestion trigger."
  schedule_expression = var.schedule_expression
  state               = var.schedule_enabled ? "ENABLED" : "DISABLED"
  tags                = local.common_tags
}

resource "aws_cloudwatch_event_target" "daily_ingestion" {
  rule      = aws_cloudwatch_event_rule.daily_ingestion.name
  target_id = var.eventbridge_target_id
  arn       = aws_lambda_function.ingest.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "${var.project_prefix}-daily-ingestion-invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ingest.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.daily_ingestion.arn
}

resource "aws_cloudwatch_log_group" "ai_orchestration_lambda" {
  count = var.ai_orchestration_enabled ? 1 : 0

  name              = "/aws/lambda/${var.ai_orchestration_lambda_function_name}"
  retention_in_days = var.ai_orchestration_log_retention_days
  tags              = local.phase8_tags
}

resource "aws_lambda_function" "ai_orchestration" {
  count = var.ai_orchestration_enabled ? 1 : 0

  function_name    = var.ai_orchestration_lambda_function_name
  role             = aws_iam_role.ai_orchestration_lambda[0].arn
  runtime          = "python3.11"
  handler          = "news_ai_orchestration.lambda_handler"
  filename         = var.ai_orchestration_lambda_package_path
  source_code_hash = filebase64sha256(var.ai_orchestration_lambda_package_path)
  timeout          = var.ai_orchestration_lambda_timeout_seconds
  memory_size      = var.ai_orchestration_lambda_memory_size
  tags             = local.phase8_tags

  environment {
    variables = merge(
      {
        AI_ORCHESTRATION_MODE  = var.ai_orchestration_managed_ai_enabled ? "managed" : "deterministic"
        ATHENA_DATABASE        = var.glue_database_name
        ATHENA_OUTPUT_LOCATION = local.athena_output_location
        ATHENA_WORKGROUP       = var.athena_workgroup_name
        DASHBOARD_BUCKET       = local.dashboard_bucket_name
        DASHBOARD_DATA_KEY     = var.ai_orchestration_weekly_refresh_enabled ? "dashboard/weekly-ai-input.json" : var.ai_orchestration_dashboard_data_key
        DATA_BUCKET            = local.data_bucket_name
        NEWS_FEEDS             = join(",", var.ai_orchestration_feeds)
        NEWS_LIMIT_PER_FEED    = tostring(var.ai_orchestration_news_limit_per_feed)
        NEWS_MAX_ARTICLES      = tostring(var.ai_orchestration_news_max_articles)
      },
      var.ai_orchestration_managed_ai_enabled ? {
        AI_ORCHESTRATION_BACKEND        = var.ai_orchestration_backend
        BEDROCK_CONNECT_TIMEOUT_SECONDS = tostring(var.ai_orchestration_bedrock_connect_timeout_seconds)
        BEDROCK_MAX_ATTEMPTS            = tostring(var.ai_orchestration_bedrock_max_attempts)
        BEDROCK_MAX_TOKENS              = tostring(var.ai_orchestration_bedrock_max_tokens)
        BEDROCK_MODEL_ID                = var.ai_orchestration_bedrock_model_id
        BEDROCK_PROVIDER                = var.ai_orchestration_bedrock_provider
        BEDROCK_READ_TIMEOUT_SECONDS    = tostring(var.ai_orchestration_bedrock_read_timeout_seconds)
        BEDROCK_TEMPERATURE             = tostring(var.ai_orchestration_bedrock_temperature)
      } : {},
      var.ai_orchestration_managed_ai_enabled && var.ai_orchestration_backend == "mistral_eu" ? {
        MISTRAL_MODEL_ID       = "mistral-small-2603"
        WEEKLY_REFRESH_ENABLED = var.ai_orchestration_weekly_refresh_enabled ? "true" : "false"
        MISTRAL_SECRET_ARN     = var.ai_orchestration_mistral_secret_arn
      } : {},
    )
  }

  lifecycle {
    precondition {
      condition = !var.ai_orchestration_weekly_refresh_enabled || (
        var.ai_orchestration_backend == "mistral_eu" && var.ai_orchestration_lambda_timeout_seconds >= 600
      )
      error_message = "Weekly refresh requires Small4 EU backend and 600-second Lambda timeout for bounded ingest, ETL and export."
    }
    precondition {
      condition = var.ai_orchestration_backend != "mistral_eu" || (
        var.ai_orchestration_managed_ai_enabled && var.aws_region == "eu-west-2" &&
        startswith(var.ai_orchestration_mistral_secret_arn, "arn:aws:secretsmanager:eu-west-2:${data.aws_caller_identity.current.account_id}:secret:") &&
        var.ai_orchestration_lambda_timeout_seconds >= 90
      )
      error_message = "EU Small4 requires managed mode, London, an existing scoped secret ARN and at least 90 seconds Lambda timeout."
    }
    precondition {
      condition = var.ai_orchestration_backend != "bedrock_converse" || (
        var.aws_region == "eu-west-2" &&
        var.ai_orchestration_bedrock_model_id == "amazon.nova-micro-v1:0" &&
        var.ai_orchestration_bedrock_provider == "amazon" &&
        var.ai_orchestration_bedrock_max_attempts == 1 &&
        var.ai_orchestration_bedrock_read_timeout_seconds <= 60
      )
      error_message = "Converse migration requires London Nova Micro, amazon provider, one SDK attempt and read timeout at most 60 seconds."
    }
    precondition {
      condition     = !var.ai_orchestration_managed_ai_enabled || var.ai_orchestration_bedrock_read_timeout_seconds <= var.ai_orchestration_lambda_timeout_seconds - 30
      error_message = "The Bedrock read timeout must leave at least 30 seconds for Lambda failed-record persistence."
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.ai_orchestration_lambda,
    aws_iam_role_policy_attachment.ai_orchestration_lambda_basic_execution,
    aws_iam_role_policy.ai_orchestration_lambda_bedrock,
    aws_iam_role_policy.ai_orchestration_mistral_secret,
    aws_iam_role_policy.ai_orchestration_weekly_refresh,
  ]
}
