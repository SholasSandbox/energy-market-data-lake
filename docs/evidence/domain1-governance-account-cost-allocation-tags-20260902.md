# Domain 1 Evidence - Account Cost Allocation Tags - 2026-09-02

## Status

Partially complete. Account-level governance tags are now applied to the five
active AWS Organizations accounts. The previously approved resource-level cost
allocation tag keys remain active. Account-tag cost allocation activation is
pending AWS Billing propagation because the `accountTag/...` keys were not yet
available for activation immediately after tagging.

## Trigger

After the management-account root user activated IAM user and role access to
Billing and Cost Management, the user requested cost allocation tags and cost
allocation coverage enablement.

AWS Billing and Cost Management documents cost allocation coverage as a
dashboard metric showing the percentage of costs without a value for selected
cost categories or cost allocation tags. It is improved by cost categories,
resource tags, account tags, and better tagging coverage; it is not a separate
standalone switch.

## Scope

- Acting account: Organizations management account `[redacted-account]`.
- Target accounts: active organization accounts only.
- Excluded account: `closed-account` / `[redacted-account]`, because it is closed.
- Tag keys: the existing approved low-cardinality governance set:
  `Project`, `Workload`, `Environment`, `Purpose`, `ManagedBy`,
  `DataClassification`, and `CostCenter`.

Out of scope: BillingAdmin assignment, budget creation or mutation, payment,
tax, alternate contacts, SCP changes, account moves, workload-resource tags,
security-service changes, Cost Optimization Hub delegated administration, and
activation of noisy/high-cardinality tags.

## Prechange Evidence

The refreshed management-account session identified account `[redacted-account]`.
The active user-defined resource-level cost allocation tags remained:

| Tag key | Status | Last updated |
|---|---|---|
| `Workload` | Active | `2026-06-17T11:49:22Z` |
| `DataClassification` | Active | `2026-06-17T11:49:22Z` |
| `Purpose` | Active | `2026-06-17T11:49:22Z` |
| `ManagedBy` | Active | `2026-06-17T11:49:22Z` |
| `CostCenter` | Active | `2026-06-17T11:49:22Z` |
| `Project` | Active | `2026-06-17T11:49:22Z` |
| `Environment` | Active | `2026-06-17T11:49:22Z` |

The target account-tag cost allocation keys were not yet present before the
change:

- `accountTag/Project`
- `accountTag/Workload`
- `accountTag/Environment`
- `accountTag/Purpose`
- `accountTag/ManagedBy`
- `accountTag/DataClassification`
- `accountTag/CostCenter`

Each active account returned no AWS Organizations account tags before this
change.

## Change Executed

The following AWS Organizations account tags were applied.

| Account | `Project` | `Workload` | `Environment` | `Purpose` | `ManagedBy` | `DataClassification` | `CostCenter` |
|---|---|---|---|---|---|---|---|
| Management / `[redacted-account]` | `energy-market` | `organization-management` | `management` | `governance-control-plane` | `aws-organizations` | `operational-metadata` | `sap-c02-lab` |
| Lakehouse workload / `[redacted-account]` | `energy-market` | `energy-market-data-lake` | `dev` | `lakehouse-data` | `terraform` | `public` | `sap-c02-lab` |
| Security Tooling / `[redacted-account]` | `energy-market` | `security-tooling` | `security` | `delegated-security-administration` | `aws-organizations` | `operational-metadata` | `sap-c02-lab` |
| Security Log Archive / `[redacted-account]` | `energy-market` | `security-log-archive` | `security` | `central-log-archive` | `aws-organizations` | `operational-metadata` | `sap-c02-lab` |
| Container Sandbox / `[redacted-account]` | `cloud-lab` | `container-sandbox` | `sandbox` | `container-lab` | `aws-organizations` | `non-production` | `sap-c02-lab` |

No account tags were applied to the closed `closed-account` account.

## Postchange Verification

Read-only postchange checks confirmed that each active account now has the
seven intended account tags and values listed above.

The seven original resource-level cost allocation tag keys still report
`Active`. No inactive high-cardinality keys, Amazon DataZone keys, IAM
principal keys, `Owner`, `Name`, `Phase`, `Lesson`, or `ProjectS3Path` keys
were activated.

## Account-Tag Activation Attempt

An immediate attempt to activate the seven account-tag cost allocation keys
returned:

```text
ValidationException: Tag keys not found:
accountTag/CostCenter, accountTag/Environment, accountTag/Purpose,
accountTag/Project, accountTag/ManagedBy, accountTag/Workload,
accountTag/DataClassification
```

This is treated as an AWS Billing propagation boundary, not as a failed
account-tagging change. AWS documentation says account tags can take up to 24
hours to become active after activation; in practice, they must first appear as
cost-allocation tag candidates before activation can succeed.

## Rollback

If these account tags need to be removed, delete only the seven keys from the
affected account with `aws organizations untag-resource`. Do not alter
resource-level tags, Billing cost allocation tag status, budgets, SCPs,
Identity Center assignments, or account placement as part of that rollback.

## Next Follow-Up

After AWS Billing propagation, run a read-only check for the seven
`accountTag/...` keys. If they appear as `Inactive`, activate exactly those
seven keys and verify they report `Active`. Then allow the normal Cost Explorer
and Billing dashboard refresh window before treating cost allocation coverage
as improved in reporting.

## Public Evidence Boundary

Do not commit raw account inventory output containing email addresses, browser
screenshots, source IPs, root-session evidence, billing-instrument data, tax
data, or private owner/contact details.

## References

- [AWS Billing - Cost allocation coverage](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/view-billing-dashboard.html#cost-allocation-coverage)
- [AWS Billing - Using account tags for cost allocation](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/account-tags-cost-allocation.html)
- [AWS CLI - update-cost-allocation-tags-status](https://docs.aws.amazon.com/cli/latest/reference/ce/update-cost-allocation-tags-status.html)

## SAP-C02 Relevance

This supports Domain 1 cost governance by extending cost allocation from
resource-level tags to account-level tags, improving showback readiness for
untaggable account-level costs while preserving low-cardinality tag keys,
public-safe evidence, and one-change-unit boundaries.
