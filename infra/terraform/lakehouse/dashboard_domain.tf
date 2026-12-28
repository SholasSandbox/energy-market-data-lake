variable "dashboard_custom_domain_name" {
  description = "Optional public dashboard hostname; empty retains the default CloudFront URL."
  type        = string
  default     = ""
}

variable "dashboard_custom_certificate_arn" {
  description = "Existing DNS-validated non-exportable ACM certificate ARN in us-east-1; no private key in Terraform."
  type        = string
  default     = ""
  validation {
    condition     = var.dashboard_custom_certificate_arn == "" || can(regex("^arn:aws:acm:us-east-1:[0-9]{12}:certificate/", var.dashboard_custom_certificate_arn))
    error_message = "CloudFront viewer certificates must be in us-east-1."
  }
}

variable "dashboard_custom_domain_zone_id" {
  description = "Existing authoritative public Route53 zone ID; no new hosted zone is created."
  type        = string
  default     = ""
}

resource "aws_route53_record" "dashboard_custom_domain" {
  for_each = local.dashboard_cloudfront_enabled && var.dashboard_custom_domain_name != "" ? toset(["A", "AAAA"]) : toset([])
  zone_id  = var.dashboard_custom_domain_zone_id
  name     = var.dashboard_custom_domain_name
  type     = each.value
  alias {
    name                   = aws_cloudfront_distribution.dashboard_static[0].domain_name
    zone_id                = aws_cloudfront_distribution.dashboard_static[0].hosted_zone_id
    evaluate_target_health = false
  }
}
