# Small 4 EU cutover and rollback package — 22 December 2026

Historical cutover preparation, subsequently executed with weekly refresh on
22December2026. Final deployed status and recovery instructions are in
`docs/runbooks/weekly-small4-operations.md`; evidence is
`docs/evidence/mistral-small4-weekly-deployed-20261222.json`.
The pending statements below record the pre-deployment review, not current status.
This is maintenance of the existing baseline and retirement migration, with IAM,
freshness, reliability and cost-governance evidence. P3 remains pending.

## Reviewable artifacts

- Runtime: `energy_market/mistral_small_runtime.py`.
- Handler: explicit `AI_ORCHESTRATION_BACKEND=mistral_eu` route in
  `lambda/news_ai_orchestration.py`; default remains `bedrock_invoke`.
- Terraform: new optional existing-secret ARN variable, conditional single-ARN
  `secretsmanager:GetSecretValue` policy in `mistral_eu.tf`, scoped environment
  configuration and London/secret/timeout preconditions. No secret value or
  secret-version resource is included in Terraform state.
- Reproducible local builder: `scripts/build_mistral_small_candidate.py`.
- Private candidate: `[private-artifact]`.
  SHA256 base64: `zFbbgJWrmzvOMYDxuI+9Z4EHO5pnDVyFizdgYYrmdnQ=`.
- Baseline rollback ZIP: `[private-artifact]`.
  SHA256 base64: `xGEB34kGMlK9nn/weSHg5gvfuelsKMHsAHcdCeaHDMw=`.
- Original configuration and proposed environment/IAM templates are private in
  `[private-artifact]`. Templates deliberately
  require the actual existing secret ARN; they are not executable approvals.

The candidate is built from the hash-verified deployed ZIP with only five Python
files added/replaced. Other210 baseline files remain byte-identical. It excludes
all evaluation helpers, fixtures, credential values and the paused Nova branch.
The working tree still contains earlier Nova preparation; do not package the
whole dirty checkout or use a broad Terraform apply.

## Local checks and limits

Eleven runtime/handler tests passed, including real process supervision with a
fake provider, stale-source rejection before secret/provider access, wrong ARN,
secret-error sanitization, redirect refusal, time bounds, price units, source
membership and private merge/override quarantine. All20 evaluated requests
match runtime request bytes exactly. Packaged application code separately passed
ten unique request hashes, private merge and override quarantine using host test
dependencies. Legacy Phase8/Phase17 checks and Terraform fmt/validate passed.

Full Linux Python3.11 x86_64 ZIP validation subsequently PASSED in the pinned
AWS Lambda base image, including bundled native rpds, exact request hashes,
private merge/quarantine and real subprocess success/rejection/deadline checks.
The container had no networking,real credentials or shared-memory IPC. This
supersedes the earlier macOS limitation; an actual deployed Lambda/provider
canary still remains pending. See
`docs/evidence/mistral-small4-linux-live-readiness-20261222.json`.

Owner subsequently selected **weekly refresh followed by AI insight within
GBP5/month**. The controlling next plan is
`docs/planning/mistral-small4-weekly-live-readiness-20261222.md`; daily/monthly
cadence examples below are historical calculations, not the selected schedule.
No AWS schedule was changed.

## Ordered readiness gates before live changes

1. Linux candidate validation is complete. Before any deployment recheck its hash. Preserve its reviewed
   source delta and record the final rebuilt hash if archive metadata changes.
2. Review real-data EU/EFTA processing, current provider training/privacy settings
   and account billing/spend limits. Earlier approval covered synthetic data;
   public model documentation does not establish account privacy settings.
3. Create or select the scoped London/account secret only under explicit live
   authorization. Expected SecretString JSON shape is `{"api_key":"<value>"}`.
   Name `energy-market/mistral-small4-eu`, ARN suffix assigned by AWS. Transfer
   through a private input file or secure mechanism; never argv, logs, Git or
   Terraform variables/state. An AWS-managed Secrets Manager key is assumed;
   a customer KMS key would need a separately reviewed decrypt policy.
4. Refresh/prepare current energy input using separately authorized ingestion,
   ETL and Athena scopes. Current live dashboard metadata remains2026-10-12,
   29/48 settlement rows. A recent export timestamp cannot make old source data
   fresh. Review selected complete news articles and the source-derived window.
5. Confirm fee-inclusive monthlyGBP5 budget with necessary secret/API, workflow,
   Lambda and logging charges. At .165/.66 USD per million and12000/4096 limits,
   31 inference reservations areUSD0.14518416 before tax/FX/support costs.
6. Authorize a revised evaluation ceiling and the precise live-change slice.
   RetainedUSD0.49590768 leavesUSD0.00409232; another fullUSD0.00468336 call does
   not fit. Keep unknown/rejected call reservations; do not reset the journals.

## Proposed live sequence after the gates and explicit authorization

- Recheck Lambda code hash/revision and role policies. Preserve a fresh private
  configuration snapshot. Stop on unreviewed drift from the baseline.
- Add only the single-secret GetSecretValue policy and approved configuration;
  install the reviewed candidate ZIP. Keep existing Bedrock permission temporarily
  for rollback; review its removal after accepted cutover, not during recovery.
- Invoke `MergeAiInsightManaged` directly with a dedicated run ID and a reviewed
  current bundle in the private lake bucket. Do not start the full workflow:
  its successful managed merge immediately proceeds to public publication.
- Reserve before the canary, capture invocation/usage once, and manually inspect
  source dates, numeric completeness/sign/units, references, output bounds and
  confidence caveat. No automatic provider retry or fallback. A failed/unknown
  result blocks publication and retains the reservation.
- Only after private canary approval, perform the separately approved public
  workflow run and observe the daily schedule. Review failure notifications and
  downstream snapshot contracts. Synthetic success does not complete this gate.

Existing Step Functions retries cover Lambda service/SDK/throttling errors.
Candidate validation/provider failures become sanitized CandidateError and are
quarantined by the existing handler. Structural checks do not prove live retry
or exactly-once billing behaviour; an ambiguous service outcome must be reviewed.

## Rollback

On canary failure or unreviewed drift, stop publication. Restore the verified
baseline ZIP and original full environment configuration from private snapshots,
then wait for Lambda update success and verify the baseline hash. Remove only the
newly added secret-read policy once the backend is restored; never delete or
rotate the secret as an implicit rollback step. Leave unrelated role policies,
data, schedules and existing artifacts untouched. Baseline Bedrock remains
subject to the original model-retirement notice; rollback buys recovery time,
not a completed migration. Record every cloud action and observed result.

Evidence: `docs/evidence/mistral-small4-integration-package-20261222.json`.
