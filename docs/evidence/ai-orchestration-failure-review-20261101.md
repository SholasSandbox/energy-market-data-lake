# AI orchestration failure review — 2026-11-01

## Scope and conclusion

Owner request: review all recent AI orchestration failures. AWS access was
read-only, account `[redacted-account]`, region `eu-west-2`, state machine
`energy-market-ai-insight-orchestration`. The review supports the readiness
tracker's baseline-maintenance allowance, Lakehouse operational evidence and
SAP-C02 Domain 3 continuous improvement. No deployment or extra workflow run
was performed.

The complete retained execution listing contained 96 executions, from
2026-08-04 through 2026-11-01: 91 succeeded and five failed. No further listing
token was returned. Every retained failed execution was inspected through its
full execution history and S3 quarantine record. Histories outside this retained
window are not covered. A historical failed status remains failed after a fix;
these are not five currently running incidents.

Since 2026-10-01 there were 35 executions: 34 succeeded and one failed. This
includes three manual verification runs on 13 October. All 20 scheduled daily
runs from 13 October through 1 November succeeded. The latest failure remains
12 October; there is no evidence of recurrence after the 13 October fix.

## All retained failures

Dates below refer to Europe/London. All five started at approximately 08:30
local time and failed in `MergeAiInsightManaged` with `PayloadValidationError`.

| Date | Rejected energy-reference shape | Run ID |
|---|---|---|
| 2026-10-12 | Required `metric` missing | `ai-insight-20261012T073009Z-[redacted]` |
| 2026-09-15 | Required `metric` missing | `ai-insight-20260915T073009Z-[redacted]` |
| 2026-09-12 | Required `reference` missing | `ai-insight-20260912T073009Z-[redacted]` |
| 2026-08-21 | Unexpected `value` property | `ai-insight-20260821T073010Z-[redacted]` |
| 2026-08-08 | Unexpected `value` property | `ai-insight-20260808T073010Z-[redacted]` |

The common failure class is model output violating the strict energy-reference
contract. These five histories do not show an IAM, Bedrock availability or
timeout cause. This does not constitute an account-wide absence-of-errors claim
or an audit of transient retries inside every successful historical execution.

For each failure:

- the `failed/workflow=ai_insight/component=merge_ai_insight_managed/` record
  remains readable and its recorded reason matches the execution history;
- `PublishDashboardSnapshot` was not entered, so that failed run did not publish
  the rejected candidate; and
- the SNS publication task succeeded. That proves SNS accepted the notification,
  not delivery to or reading of an individual mailbox.

## Current deployment and recovery evidence

Lambda is `Active`, last update `Successful`, with code SHA-256
`xGEB34kGMlK9nn/weSHg5gvfuelsKMHsAHcdCeaHDMw=`, matching the final deployed
13 October package. That fix embeds the actual schema and provides complete
evidence-backed energy-reference objects. Existing reference normalization
removes unsupported reference metadata while strict validation rejects missing
required fields. No further schema weakening is recommended.

Today's execution started at 07:30:08 UTC / Europe/London, after the seasonal
clock change. It returned `SUCCEEDED` and `dashboard_snapshot_published` for
`ai-insight-20261101T073009Z-[redacted]`. The successful output includes an
immutable snapshot key, managed Bedrock mode, one insight and 18 articles.
This is evidence of workflow recovery, not a guarantee of future model compliance.

## Separate open reliability issue

Today's actual stored energy input still has `generated_at`
`2026-10-12T23:27:30Z` and record date `2026-10-12`. The 13 October refresh
therefore did not become a continuing data-refresh mechanism. This is stale
current-market evidence even though the workflow succeeds. The previous
refresh also recorded incomplete GB demand coverage. This review did not
perform a new completeness or semantic-grounding audit of today's insight.

Recommended operational follow-up is a bounded end-to-end refresh design with
explicit source-date/coverage checks and publication gating. The previous
monthly-refresh proposal remains a separate task; successful daily AI runs do
not refresh market data. Monthly snapshots alone cannot satisfy the P3
contract's 36-hour current structured-data gate. Deterministic reference
construction and evidence-identity validation would further reduce dependence
on model formatting, but were not implemented during this read-only review.

## Evidence and continuity

Raw execution listing, histories and quarantined payload copies were saved
privately under `/private/tmp/ai-orchestration-review-20261101` (listing also at
`/private/tmp/ai-orchestration-review-20261101-executions.json`). Temporary
retention is not durable; this note preserves the bounded findings. It avoids
copying full model/news payloads into the public repository.

Review complete; no AWS state transition occurred. The next tracker programme
item remains P3 local retrieval after explicit continuation. That transition is
pending. A new recurring-refresh or reference-hardening workstream needs a short
bounded plan, not an automatic continuation from this review. No commit or
push; pre-existing modified and untracked files were preserved.
