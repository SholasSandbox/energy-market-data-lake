# Managed AI missing-metric maintenance — 2026-10-13

## Scope and evidence

The owner supplied a failure notification for run
`ai-insight-20261012T073009Z-[redacted]`. It reports that
`merge_ai_insight_managed` rejected `insights.0.energy_references.0` because
`metric` was missing. The original quarantined model response was not inspected.
Following explicit owner authorization, the deployed package was inspected,
the fix deployed and bounded verification performed as recorded below.

This is maintenance of the existing managed-AI baseline, allowed by the
SAP-C02 readiness tracker's status/evidence rules and active interview-linked
AI workstream. It supports Lakehouse contract validation, operational failure
handling, and Domain 3 continuous improvement. It does not start P3 retrieval.

## Local change and rationale

The prompt previously named a repository schema path that a remotely invoked
model cannot read. It now embeds that schema and explicitly requires source,
metric and reference, maps source_reference to reference, and requires the
metric to be a field present in the cited energy record. It also supplies exact
source/metric/reference objects for non-null supported metrics and directs the
model to copy them, rather than substituting numeric values for source locations.

The strict validator and normalization boundary remain intact. Missing metrics
are not guessed: a record can contain multiple metrics, and filling one in
would risk misrepresenting the model's claim. No new invocation retry or
deterministic substitution is introduced. Embedding the schema adds input
tokens; model compliance remains probabilistic and requires live verification.

## Validation

- `scripts/check_phase17a_managed_ai_adapter.py`: passed, including the exact
  missing-metric rejection and handler quarantine/no-valid-artifact regression.
- `scripts/check_phase8_handlers.py`: passed.
- `git diff --check`: passed.

These local checks used fake clients. The subsequent live work is recorded
below. No commit or push performed. Existing unrelated working-tree changes
were retained.

## Authorized deployment and boundaries

The owner explicitly instructed: "deploy it to AWS, I authorise you".
STS confirmed account `[redacted-account]`. The existing target is
`energy-market-news-ai-orchestration` in `eu-west-2`, Python 3.11, with a
120-second Lambda timeout, 60-second Bedrock read timeout, one SDK attempt,
Mistral Ministral 3 8B and a 1,600-output-token cap.

The downloaded live archive matched the local handler, shared validation module
and output schema. Only `energy_market/managed_ai.py` was replaced in a copy
of that archive; all other archive entries and dependencies were preserved.
Updates used the observed Lambda revision ID to guard against concurrent changes.
IAM, environment, state machine, model, scheduling and timeout configuration
were not changed. Two smoke workflows were used because the first revealed an
additional reference-value defect. Each followed the existing managed path and
normal validated public snapshot publication. Input schema/reference context
adds prompt tokens; exact charges are not yet available.

Rollback: the prior deployed archive is hash-verified and saved outside the
repository at `/private/tmp/ai-metric-deploy-20261013/rollback.zip`. Restore it
with `aws lambda update-function-code` for the same target using a freshly
read revision ID if a code regression occurs. The private temporary directory
also contains prechange metadata and smoke artifacts; do not publish its raw
metadata or signed download URL. Temporary retention is not a durable backup.

| Package | Base64 SHA-256 |
|---|---|
| Prechange rollback | `2mQv/Gilj5t1ZhzfD4gFLiV1SayTQkKAg+vf1clgkaM=` |
| Initial schema prompt | `2qKtK+3Oi8ljcd+KhT8fQAO9Z+fUPb2oHN2hjjYpWWo=` |
| Final exact-reference prompt | `xGEB34kGMlK9nn/weSHg5gvfuelsKMHsAHcdCeaHDMw=` |

Lambda confirmed `Active` / `Successful` and the final package hash.

## Live validation

The first smoke, `missing-metric-fix-verification-20261013`, succeeded in
8.221 seconds and published a snapshot. Independent artifact checking found
that the model used `132.06` and `31687.0` as source references. Although the
schema accepted those strings, they did not identify the source. That prompted
the bounded exact-reference prompt correction above; this first smoke is not
treated as citation-correct proof.

The final smoke, `missing-metric-fix-verification-v2-20261013`, returned
`SUCCEEDED` and `dashboard_snapshot_published` for
`ai-insight-20261012T231911Z-[redacted]`. The stored `ai_insight` and latest public
snapshot passed independent local schema validation. Both energy references
(`demand_mw` and `system_buy_price_gbp_mwh`) matched the input record's source,
non-null metric and exact source_reference. This verifies workflow recovery
and energy-reference identity for this run, not universal model correctness.

The input energy record is dated `2026-08-21`. This pre-existing source freshness
problem remains outside this deployment slice. A successful orchestration
does not prove current-market accuracy or readiness of the planned P3 analyst
path. Schema validation remains fail-closed, but it is not a complete grounding
or freshness validator. Future model compliance remains probabilistic.

## Next step and state

The mitigation is deployed and the final managed workflow is verified successful. The tracker
programme's next item remains P3's bounded local
retrieval benchmark after explicit continuation; that transition has not occurred.
