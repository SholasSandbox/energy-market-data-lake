# Proposed reference to an existing secret. No credential value enters state.
data "aws_iam_policy_document" "ai_orchestration_mistral_secret" {
  count = var.ai_orchestration_enabled && var.ai_orchestration_managed_ai_enabled && var.ai_orchestration_backend == "mistral_eu" ? 1 : 0
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.ai_orchestration_mistral_secret_arn]
  }
}
resource "aws_iam_role_policy" "ai_orchestration_mistral_secret" {
  count  = var.ai_orchestration_enabled && var.ai_orchestration_managed_ai_enabled && var.ai_orchestration_backend == "mistral_eu" ? 1 : 0
  name   = "${var.project_prefix}-ai-orchestration-mistral-secret"
  role   = aws_iam_role.ai_orchestration_lambda[0].id
  policy = data.aws_iam_policy_document.ai_orchestration_mistral_secret[0].json
}
