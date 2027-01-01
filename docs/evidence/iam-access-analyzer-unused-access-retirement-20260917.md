# IAM Access Analyzer Unused-Access Retirement - 2026-09-17

## Status

Completed. The paid account-level unused-access analyzer and its findings were
deleted after the pre-deletion snapshot was captured.

## Trigger and Decision

The shared monthly budget reached USD 10.371 against its USD 10.00 limit. Cost
Explorer attributes USD 5.20 of September charges to unused-access analysis in
workload account `[redacted-account]`:

- usage type: `USE1-AccessFinding-Monitored-IAM-Resources`;
- operation: `UnusedAccessAnalysis`;
- USD 5.00 charged on 2026-09-01 and USD 0.20 on 2026-09-14.

The charge is for IAM principals, not workload resources in `us-east-1`.
AWS charges unused-access analysis per IAM user or role analyzed, so increasing
the 90-day tracking period would not reduce the charge. The analyzer was not
part of an active, repository-governed remediation workflow. The approved
remediation is to delete the analyzer and accept loss of its findings; no IAM
role, policy, workload, or free policy-validation capability is changed.

## Analyzer Snapshot

| Field | Value |
|---|---|
| Account | `[redacted-account]` / workload account |
| Region | `us-east-1` (control-plane location only) |
| Name | `[redacted-analyzer]8` |
| Type | `ACCOUNT_UNUSED_ACCESS` |
| Created | 2026-01-18T17:23:28Z |
| Status before deletion | `ACTIVE` |
| Tracking period | 90 days |
| Analysis rule | none |

## Active Findings Preserved Before Deletion

The following 24 active findings were refreshed on 2026-09-17. Resource ARNs
and finding identifiers are intentionally omitted; account, resource type, and
resource name are sufficient for an auditable recovery inventory.

| Finding type | Resource type | Resource name |
|---|---|---|
| Unused IAM role | IAM role | `AllyGallery-AllLambdas-Role` |
| Unused IAM role | IAM role | `MediaGalleryDeployRole` |
| Unused IAM role | IAM role | `AllyGallery-GitHubActions-Deploy-Role` |
| Unused permission | IAM role | `media-gallery-lambda-layer-MediaListLambdaRole-ZQb1lt09o6wO` |
| Unused IAM role | IAM role | `media-gallery-lambda-MediaApiLambdaRole-NgLhSawDPW5b` |
| Unused IAM role | IAM role | `media-gallery-lambda-S3ProcessorLambdaRole-9lyKTXVJCLqc` |
| Unused IAM role | IAM role | `media-gallery-lambda-MediaListLambdaRole-V1buHobtbuhE` |
| Unused permission | IAM role | `AmazonSageMakerS3TablesRoleForLakeFormation` |
| Unused IAM role | IAM role | `media-gallery-lambda-layer-RekVideoTopicPublishRole-C6ogAzD88xmK` |
| Unused permission | IAM role | `media-gallery-lambda-layer-VideoResultsLambdaRole-uznIFSNmrMB0` |
| Unused IAM role | IAM role | `media-gallery-lambda-layer-VideoAnalysisLambdaRole-gwN4WeuNp0Of` |
| Unused permission | IAM role | `media-gallery-lambda-layer-MediaApiLambdaRole-5dAS3Fi0TLzj` |
| Unused IAM role | IAM role | `media-gallery-lambda-layer-S3ProcessorLambdaRole-ELPdMsNQAwW9` |
| Unused permission | IAM role | `saa-lab-auto-start-lambda-role` |
| Unused permission | IAM role | `saa-lab-idle-shutdown-lambda-role` |
| Unused permission | IAM role | `serverless-lab-scheduler-role` |
| Unused permission | IAM role | `energy-market-lambda-role` |
| Unused IAM role | IAM role | `serverless-lab-api-role` |
| Unused permission | IAM role | `serverless-lab-worker-role` |
| Unused permission | IAM role | `energy-market-glue-role` |
| Unused permission | IAM role | `AmazonSageMakerAdminIAMExecutionRole` |
| Unused permission | IAM role | `energy-market-ai-orchestration-lambda-role` |
| Unused IAM role | IAM role | `energy-market-athena-query-role` |
| Unused permission | IAM user | `[redacted-user]` |

## Deletion and Validation

At 2026-09-17 11:49 BST, the authorized workload-account administrator ran:

```bash
aws accessanalyzer delete-analyzer \
  --region us-east-1 \
  --analyzer-name [redacted-analyzer]8
```

Immediate postchange verification queried the named analyzer in `us-east-1`
and returned an empty list. The analyzer is absent.

## Follow-up

AWS may retain already-incurred September charges; the action prevents future
analyzer charges. Recreate an unused-access analyzer only after a separately
approved review cadence and cost-owner decision.

## Scope Boundary

No IAM identities, permissions, SCPs, application resources, schedules,
budgets, or payment settings are included in this change.

## Tracker Mapping

Supports the tracker cost-control and continuous-improvement outcomes through
evidence-backed removal of an unjustified recurring governance cost.
