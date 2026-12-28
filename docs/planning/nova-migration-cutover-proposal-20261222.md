# Proposed Nova Micro migration — 22 December 2026

**Status: prepared and locally tested; requires owner approval.**

The direct Mistral candidate failed the wider paid quality screen: one output
changed GBP/MWh to GBP/GWh without changing the price value. Paid Mistral testing
stopped when this was found. Across eight calls, computed list-rate usage is
US$0.00242055 and retained reservations are US$0.01632. No model or AWS resource
has been changed. The original diagnostic and all later calls remain counted.

## Proposed decision and alternatives

Evaluate `amazon.nova-micro-v1:0` on Bedrock in `eu-west-2`. Current live metadata
reports ACTIVE and on-demand inference. It preserves the existing AWS workflow
and IAM authentication, avoiding another provider credential and billing balance.
This is a candidate, not a proven quality winner. The failure justifies revisiting
the earlier AWS-native alternative; it does not justify silent provider fallback.

Further Mistral prompt tuning is not selected for this bounded slice because
the corrected prompt still produced a material unit error. The added deterministic
unit check now rejects that exact failure class, but rejection alone does not
make the candidate pass its reliability gate. No larger-model shopping list,
cross-region deployment, new framework or UI work is proposed. If Nova fails,
stop and report the failing gate before selecting anything else.

## One approval covers this bounded sequence

1. At most **20 synthetic Nova inference calls**: ten eligible cases twice each.
   Review the first result before continuing, then review small groups. Stale and
   injection fixtures stay local. Every call reserves before dispatch; retain
   prior Mistral spend, stop on failure/unknown outcome, and do not retry or repair.
2. Only if all quality, schema, reference, units, usage and latency gates pass,
   refresh the existing source input for **21 December** through existing
   ingestion, ETL, direct partition registration and Athena generation. Publish
   only validated input. Current published data is still 12 October; the latest
   existing curated partition is 20 December. A current-market canary must not
   use that stale published input. ETL is one two-worker run with a ten-minute
   per-run timeout; no new recurring refresh schedule.
3. Update only the existing orchestration Lambda package/configuration and its
   model-scoped inline IAM policy. Switch to explicit `bedrock_converse`, Nova
   Micro and the `amazon` request configuration. Invocation remains in London.
4. Run one private merge canary without publishing a public snapshot. Manually
   check its real public-data values, units, references, source dates and claims.
   Only after that passes, run at most one normal end-to-end publication workflow.
   Source/model evidence remains distinct from synthetic evaluation results.
5. On cutover regression restore the preserved package/configuration/IAM policy.
   Retain the existing daily schedule. Record seven subsequent daily observations
   as follow-up evidence; they cannot be claimed complete today.

This approval would permit the listed AWS mutations and public-data model calls.
It would not authorize purchases, a subscription, additional provider fallbacks,
other cloud resources, broad IAM changes, commit or push.

## Costs and accounting

| Item | Verified rate or allowance |
|---|---|
| London Nova input | US$0.049/million tokens |
| London Nova output | US$0.196/million tokens |
| One call reservation: 12,000 input / 1,600 output | US$0.0009016 |
| Twenty synthetic calls | US$0.018032 |
| Two additional canary/publication calls | US$0.0018032 reserved |
| 31 daily calls at the same token allowances | US$0.0279496 inference reservation |
| One-off migration planning ceiling | **£1 including fees** |
| Owner's recurring model/support ceiling | **£5/month including fees** |

London pricing was retrieved from the [official regional AWS price list](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonBedrock/current/eu-west-2/index.json).
This route needs no separate provider subscription or new stored API secret.
Typical existing ETL compute has been about US$0.04; a ten-minute two-worker
Glue 4.0 run is approximately US$0.147 compute. Existing Lambda, Athena, S3 and
logs add small usage. These are planning figures before tax/FX, not invoice
guarantees or an account-wide cost cap. Pre-existing account costs are separate.

Live `CountTokens` returns that Nova Micro is unsupported. The proposed policy
uses the fixed small synthetic requests, the existing UTF-8 byte screen,
conservative 12,000-token reservations and actual returned usage checks. This
does **not** prove an exact pre-dispatch token count or enforce the provider's
invoice. Unknown/excess usage stops testing with reservations retained. Owner
approval includes this explicit accounting-policy change; no fake exact token
evidence will be supplied to the existing exact-count runner.

## Prepared implementation and validation

- Explicit Nova handler route; deployment configuration controls the backend and
  model, and workflow-supplied model/endpoint overrides are rejected.
- Source-date freshness is checked separately from export timestamp. Model input
  uses up to six newest fresh complete news objects fitting the byte screen;
  no article text is truncated and the persisted source bundle remains intact.
  Input-selection counts are returned for operational visibility.
- Schema and reference membership remain strict. A narrow unit guard rejects
  monetary prices expressed per GWh/kWh/Wh instead of the contract's MWh units.
  This is not a complete semantic verifier; manual evaluation and canary remain.
- Nine offline Nova runtime/handler checks pass, including stale-source date,
  stale timestamps, article selection/budget, injection, unit regression,
  private artifact write and failed-record/no-invocation on an event override.
- Existing managed adapter/Phase 8 handler checks and candidate checks pass.
  Terraform format/validate and whitespace checks pass. No Terraform apply,
  paid Nova call, private/public canary or cloud mutation has occurred.

The candidate ZIP changes exactly three entries: `news_ai_orchestration.py`,
`energy_market/retirement_candidates.py` and `energy_market/nova_runtime.py`.
All existing dependencies and canonical schema are preserved.

- Candidate SHA-256: `pnARjbw4ZQCR/FqfiZegXH1F/6YF4NX9VkeYcppYUwA=`.
- Prior deployed SHA-256: `xGEB34kGMlK9nn/weSHg5gvfuelsKMHsAHcdCeaHDMw=`.
- IAM action: `bedrock:InvokeModel` on exactly
  `arn:aws:bedrock:eu-west-2::foundation-model/amazon.nova-micro-v1:0`.
- Existing target: `energy-market-news-ai-orchestration`, account `[workload-account]`.

Private rollback package, full Lambda metadata, proposed environment/IAM policy
and candidate ZIP are under `[private-artifact]`.
The rollback hash was verified. Temporary storage is not durable backup; full
metadata includes an expiring signed download URL and stays outside Git. Use a
fresh Lambda revision ID before any update. Preserve unrelated dirty worktree
changes and stop if an unrelated infrastructure mutation becomes necessary.

Exact fixture/request hashes and machine-readable bounds are in
`nova-migration-cutover-proposal-20261222.json`. This work maps to tracker-approved
baseline retirement maintenance, Lakehouse reliability and Domain 3 quality/cost
controls. **Next maintenance item: owner approval of this alternative's evaluation
and conditional cutover. Production migration and P3 remain pending.**
