# Weekly refresh and AI insight: live readiness — 22 December 2026

**Executed:**weekly chain deployed and verified on22December2026. The proposal
below is historical preparation; final state is recorded in
`docs/evidence/mistral-small4-weekly-deployed-20261222.json` and
`docs/runbooks/weekly-small4-operations.md`.

Owner selected **weekly refresh followed by AI insight, within GBP5/month**.
This is the controlling operating preference for the baseline migration;
it supersedes daily/monthly cadence proposals, not cloud-change authorization.
No schedule, secret, IAM policy, Lambda, ETL or dashboard was changed.

## Verified transition

The exact candidate ZIP `zFbbgJWrmzvOMYDxuI+9Z4EHO5pnDVyFizdgYYrmdnQ=` passed
full Linux Python3.11 x86_64 validation in the official AWS Lambda image pinned
by digest0140f355eecd3de698dac44b989644e37ac1eb0638859eb1183f77763f6b2157.
Bundled rpds loaded, ten unique request hashes matched, private merge and
quarantine passed, and real subprocess success, rejected output and deadline
termination passed. Network was disabled, no shared-memory IPC was available,
and no real credentials were mounted. This is container validation, not a live
AWS Lambda/provider canary. Reproduce with:

```bash
.venv/bin/python scripts/validate_mistral_small_linux.py \
  [private-artifact]
```

## Readiness gates

| Gate | Observed state | Remaining work |
|---|---|---|
| Linux ZIP/runtime | Passed | Live canary remains separate |
| Deployed baseline | Same hash, Active/Successful,512MiB,120s,Python3.11 x86_64 | Recheck revision immediately before any update |
| Secret | No matching scoped Mistral secret | Explicitly authorized secure creation and exact-ARN read policy |
| Provider privacy | Earlier training-disabled/synthetic attestation retained; current settings not independently verified | Account browser host unavailable; real-data EU/EFTA scope must be approved |
| Source date | Published2026-10-12; latest GB catalog partition2026-12-20 | Refresh recent complete-day GB data and export, checking actual values/date/coverage |
| Refresh chain | Daily ingestion disabled; targets ingestion Lambda only | Implement/test complete weekly ingest→ETL→partition→export→AI sequence |
| AI schedule | Daily07:30UTC enabled | Replace only under live authorization, once weekly refresh dependency is proven |
| ETL cost/recovery |2G.1X workers,zero retries,bucket versioning enabled; stored timeout2880min | Use bounded per-run timeout, preserve prior versions; no unbounded refresh |
| Athena | Enabled enforced shared workgroup; no scan cutoff | Bound/review export scans; do not alter shared settings silently |
| Canary budget |USD0.49590768 retained; next full call0.00468336 | Proposed ceilingUSD0.55, pending explicit acceptance |

## Weekly sequence to prepare and review locally next

Use existing resources/contracts and fail before AI/publication on incomplete
refresh. Do not enable the disabled daily rule as a substitute for this chain.

1. Once weekly, select the prior complete GB settlement date. Proposed default
   Monday07:30UTC, processing Sunday; timezone choice remains configurable.
2. Invoke existing Elexon ingest for that explicit date. Validate GB raw values,
   date and coverage; a generic HTTP200 or partial multi-source result is not
   evidence of complete GB input. Do not expand ENTSO-E repair scope implicitly.
3. Start existing two-worker Glue job with per-run **5-minute timeout** and no
   retries. Existing script overwrites historical partitions; preserve versions
   and stop on timeout/failure. Recent observed run121s suggests feasibility,
   not a guarantee; do not extend time automatically if data volume grows.
4. Register only the verified new GB partition, then run the existing dashboard
   export against bounded/reviewed Athena scans. Its current generator uses AWS
   CLI, so it cannot simply be imported into the deployed Lambda. Prepare the
   execution mechanism and IAM changes before selecting a scheduler/runner.
5. Validate exact source date, finite prices/demand and visible settlement
   coverage. Update authoritative input only after validation; retain recovery
   copies. Keep dashboard publication separate from the private migration canary.
6. Only after refresh success, build the normal input bundle and invoke Small4.
   Retain the one-day source freshness guard; it applies at the weekly run.
   Between runs, show the last successful date, not a claim of daily freshness.
7. Publish only reviewed/canonical output and retain failure notifications.
   Switch off the old daily AI trigger only within the authorized cutover; do
   not leave duplicate weekly/daily invocations or unrefreshed daily model runs.

This dependency chain is a local implementation task still pending, not an
already configured recurring service. An AWS-hosted continuation of the existing
Step Functions workflow is preferred if IAM and export execution can stay small;
compare an existing CI runner before adding new always-on infrastructure.

## Five-run month cost envelope

London price list verified: GlueUSD0.44/DPU-hour, Secrets ManagerUSD0.40/secret
month andUSD0.000005/API request. Mistral EU input/outputUSD0.165/0.66 per million
includes10% regional premium. No free tier assumed.

| Item | Five-run monthly amount USD |
|---|---:|
| Small4 full12000/4096 allowances |0.02341680|
| One secret and five reads |0.40002500|
| Five Glue runs,2DPU×5min max each |0.36666667|
| Subtotal |0.79010847|
| Planning allowance: ingestion,Lambda,workflow,Athena,S3/logs |0.50000000|
| Planning total |1.29010847|

This is a planning envelope, not measured billing or a provider-enforced invoice
cap. At a deliberately conservative planning conversion ofUSD1=GBP1 (not a
verified exchange rate), plus assumed20% tax and5% conversion/payment buffer,
it is aboutGBP1.63/month. GBP5 ceiling remains binding. Recheck actual tax,
FX/provider fees and resource volumes before approval; exclude unrelated account
spend from this workload estimate. Stop rather than silently add retries/backfill,
longer ETL or additional scheduled calls. Partial failed runs also consume cost.

Proposed revised evaluation ceilingUSD0.55 allows one private canary and one
subsequent public workflow call: retained totalUSD0.50527440. This is not yet
approved and does not change the GBP5 recurring ceiling.

## Next decision after local weekly-chain implementation

Present the concrete weekly workflow/IAM/export/schedule diff and rollback for
approval together with secure secret creation, one bounded source refresh,
real-data EU processing/privacy attestation and revised canary ceiling. Do not
request deployment approval for an unimplemented weekly chain. First prove a
private current-data canary, then enable the reviewed weekly publication route.

Tracker mapping: baseline retirement migration, runtime portability, source
freshness, resilience, least-privilege IAM and cost governance. P3 remains pending.
Sources: [Mistral](https://docs.mistral.ai/inference/pricing),
[regional processing](https://docs.mistral.ai/inference/regional-inference),
[Secrets Manager](https://aws.amazon.com/secrets-manager/pricing/),
[Glue](https://aws.amazon.com/glue/pricing/).
