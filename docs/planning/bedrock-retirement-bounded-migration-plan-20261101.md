<!-- markdownlint-disable MD013 MD060 -->

# Bedrock retirement: bounded comparison and implementation plan

**Date:** 1 November 2026. **Status:** local adapters and evaluation controls implemented/offline tested; paid evaluation and deployment pending. The owner-approved update below controls current maintenance scope; subsequent comparison/sequence sections retain the initial plan for context.

## Owner-approved proportionate accounting update

The owner accepted direct `ministral-8b-2512` and the existing Chat Completions
adapter as the maintenance focus. Use the pinned official local tokenizer for
**cost estimates**, retaining the complete canonical schema and request hash.
Hosted schema expansion remains unverified; exact local/provider input-count
equality is not an evaluation prerequisite. No Responses API migration or
Haiku cross-region exception is required for cost estimation. 3B remains excluded
by the owner's prior quality evaluation. Nova/Haiku screening is comparison
evidence, not an active paid challenger or production selection.

Prepare twenty direct-8B attempts: ten eligible synthetic cases, twice each.
Repeat stale/injection blocks locally, without inference. Before every dispatch,
durably reserve 12,000 input plus 1,600 output tokens at refreshed direct rates;
retain all reservations without refunds and keep the $0.50 stop ceiling. At
$0.15 per million in both directions, twenty reservations total $0.04080.
The measured local estimates with maximum output total about $0.00903420 for
those twenty attempts. These are planning amounts, not observed charges.

The input allowance is an **estimated-policy reservation**, not a proven
pre-dispatch hosted token cap. Record returned usage, input-estimate difference
and actual-usage cost from the first authorized call onward. A difference from
the local count is acceptable while usage remains inside reserved allowances;
unknown usage, excess usage, timeout or rejected output halts further dispatch.
No retries or automatic continuation after an unknown outcome. Local reservations
cannot enforce the provider's bill or undo charges from a rejected response.

This update authorizes local preparation only. Provider access/privacy/lifecycle
and current-price preflight still precede separately authorized paid evaluation;
production integration, AWS mutation and promotion remain separately gated.
P3 remains pending explicit continuation. Follow the current evaluation runbook
and newest handover entry when historical text below describes stricter counting
or the initial two-candidate screen.

## Decision and scope

Evaluate exactly two candidates for replacing the existing scheduled insight model:

1. Direct Mistral `ministral-8b-2512`, the leading candidate for model continuity and schema-constrained generation.
2. Bedrock London `amazon.nova-micro-v1:0`, the AWS-native challenger for operational simplicity.

This is a conditional recommendation, not a measured quality winner. Prefer Nova if it passes all quality gates and its regional availability/lifecycle are confirmed: it avoids a new provider credential, external billing and egress dependency. Prefer direct Mistral if Nova fails the output/evidence gates and Mistral passes. If neither passes, stop and propose one separately bounded alternative; do not expand the shortlist automatically.

The account-specific AWS Health notice supplied by the owner names the current `mistral.ministral-3-8b-instruct`: Legacy from 25 October 2026, inaccessible from 25 April 2027, with possible earlier withdrawal following inactivity. This overrides conflicting public catalog metadata for planning. The notice covers Bedrock Ministral 3 3B/8B/14B; swapping sizes there is not remediation. The earlier investigation records the event provenance.

This work supports tracker baseline maintenance, Lakehouse credibility, governance/cost controls and SAP-C02 Domain 3 continuous improvement. It does not select the future P3 retrieval-generation model, resume P3, change the tracker, add agents, expand UI or authorize cloud changes. The deliverable here is a comparison and reviewable plan only.

## Evidence-backed comparison

| Criterion | Direct Ministral 3 8B | Bedrock Nova Micro |
|---|---|---|
| Exact candidate ID | `ministral-8b-2512` | `amazon.nova-micro-v1:0` |
| Public lifecycle evidence | Mistral card says General Availability | AWS card says Active |
| Account-specific readiness | Mistral workspace/key/model access unverified | Lakehouse account access and regional metadata unverified |
| Transport | Stateless HTTPS chat completions | Boto3 Bedrock Runtime `converse` |
| Authentication | Dedicated provider key | Existing Lambda execution role, model-scoped permission |
| Output contract support | Custom JSON Schema supported; repository schema compatibility must be tested | Card explicitly says native structured outputs unsupported; rely on prompt plus strict local validation |
| Model continuity | Closest named model-family match; serving/tokenization can differ | Different provider/model; task quality must be demonstrated |
| Processing location | Global endpoint has no location commitment; optional EU/EFTA endpoint costs 10% extra | Public card lists in-region London support; verify with account preflight |
| Billing and controls | Separate Mistral invoice, usage alerts and credential rotation | AWS invoice and existing budget framework, with service-filter review |
| Incremental infrastructure | One secret and outbound HTTPS; no new NAT gateway permitted in this slice | No new secret or network resource expected |
| Primary uncertainty | Full schema support, key governance and external-provider behavior | JSON/reference compliance without native schema enforcement |

Public lifecycle cards are screening evidence only. Before any paid evaluation, check current notices and exact candidate metadata in the intended account and region. A minimum-availability date is not a retirement date. The current model's public-card conflict demonstrates why a card alone cannot close this gate.

### Alternatives screened out

| Alternative | Why excluded from this bounded evaluation | Revisit condition |
|---|---|---|
| Direct Ministral 3B `ministral-3b-2512` | Owner confirmed on 1 November that an earlier 2026 evaluation found it inadequate; the original report has not been located in the bounded repository/history search | A material requirement/model change and explicit owner request to revisit |
| Bedrock Ministral 3 3B/14B | Same retirement notice as current 8B | A distinct supported successor with verified lifecycle appears |
| Bedrock Mistral Small `mistral.mistral-small-2402-v1:0` | Retrieved card does not list London; not a like-for-like regional swap | Verified suitable London offering without topology expansion |
| Bedrock Mistral Large 3 | Much larger model; no demonstrated quality need; direct-provider Large 3 also has announced retirement, though that does not prove Bedrock retirement | Both primary candidates fail and an exact supported Bedrock lifecycle/price is verified |
| Direct Ministral 14B or Mistral Small 4 | Plausible escalation, but adding candidates before evidence increases evaluation work | Direct 8B fails a documented quality gate |
| Batch inference | Adds asynchronous job handling for one daily request; token savings are negligible | Real batch volume makes orchestration overhead worthwhile |
| Self-hosting or a new orchestration framework | No requirement justifies compute/runtime/operations expansion | A separately approved architectural requirement exists |

## Costs and limits

USD, standard uncached text inference. No tax, credits, caching or volume discounts assumed.

| Route | Input / million | Output / million | 30 requests at historical token profile |
|---|---:|---:|---:|
| Current Bedrock London Ministral 8B, published list price | $0.23 | $0.23 | $0.04087 |
| Direct Mistral 8B, global | $0.15 | $0.15 | $0.02665 |
| Direct Mistral 8B, optional EU/EFTA processing | $0.165 | $0.165 | $0.02932 |
| Nova Micro, indicative AWS published reference rate | $0.035 | $0.14 | $0.00831 |

Historical profile is 5,260 input plus 663 output tokens from Phase 17N. Tokenizers and today's larger schema-bearing prompt can differ. Nova's rate comes from an AWS article, not a verified current London quote: it is an indicative comparison only, and regional price confirmation is a pre-evaluation gate. The current model price may also change during Legacy; the published list price is not a guarantee of the future bill.

One new Secrets Manager secret at the published $0.40/month example rate, plus 30 reads at $0.05/10,000 calls, adds about $0.40015/month. Direct global Mistral plus that secret is approximately **$0.42680/month**, versus $0.04087 for the current model's token-only baseline. Confirm regional secret charges before deployment. This is still inexpensive, but not an overall saving under these assumptions. Existing Lambda, workflow, storage and log costs remain additional; verify budget service coverage includes any new Secrets Manager spend.

Do not introduce a customer-managed encryption key or NAT gateway merely for this migration. Default managed encryption and an exact secret-read grant are proportionate for the public-data lab, subject to existing controls. A private-network requirement that demands new egress infrastructure stops this slice for a revised cost/design decision.

Proposed evaluation envelope, requiring separate paid-evaluation authorization:

- Two candidates, 12 cases each, two runs per case: at most 48 inference attempts. Automatic inference retries disabled; every attempt counts, including timeouts. No current-model baseline calls are necessary: use retained evidence, noting non-matched historical conditions.
- Maximum 12,000 input tokens and 1,600 output tokens per attempt. Count with a supported tokenizer where available; otherwise use a documented conservative bound and refuse unbounded requests. Never equate characters/4 with a hard token cap.
- Reserve worst-case request cost before dispatch from a single-process ledger; stop before the next call if total reservation exceeds $0.50. No parallel evaluator or multi-instance spend ledger in this slice. Unknown outcomes consume the reservation. At $0.165 per million in both directions, all 48 calls would reserve $0.107712, leaving headroom; reconfirm rates before execution.
- Evaluation performs no S3 writes, Athena queries, workflow starts or dashboard publication. Use locally prepared, public-safe fixtures only. Record usage and latency locally, without full prompts or credentials in logs.
- Production candidate target: at most $0.01 inference per accepted insight and $1/month incremental recurring cost at one daily run, plus measured existing workflow overhead. These are acceptance thresholds, not AWS budget hard stops or authorization to incur charges.

## Implementation sequence and file boundaries

| Step | Work and likely files | Exit evidence |
|---|---|---|
| 1: local contract and fixtures | New migration-specific fixture directory and small offline evaluation manifest; retain P3 holdout isolation | Twelve reviewed public-safe cases, expected references/outcomes and fixture hashes |
| 2: common result boundary | `energy_market/managed_ai.py`: extract transport-neutral text parsing; return validated candidate payload plus sanitized usage/model/finish/latency metadata internally | Legacy Bedrock parser checks pass; new adapters cannot bypass validation |
| 3: direct adapter | Small separate module, e.g. `energy_market/mistral_api.py`; HTTPS client with explicit connect/read limits, bearer header, pinned model, response-size cap and `response_format: json_schema` | Fake transport tests cover success and each material failure; no live credentials required |
| 4: Nova adapter | `managed_ai.py` or a small Bedrock module; `converse`, content text blocks, `inferenceConfig.maxTokens`, stop reason and usage extraction | Fake Converse tests; model family must not fall through the existing Anthropic default |
| 5: handler selection | `lambda/news_ai_orchestration.py`: explicit backend enum (`bedrock_invoke`, `bedrock_converse`, `mistral_api`), allowlisted configured model; preserve old defaults until promotion | Both candidates reach the same normalization, schema, reference checks and failure handling |
| 6: evaluation runner | One local runner and sanitized results JSON/Markdown; no cloud mutation APIs | Numeric gates and cost per accepted insight; choose one winner |
| 7: winner-only infrastructure proposal | `infra/terraform/lakehouse/{variables,lambda,iam}.tf`, examples and README; adjust budget service filter only if needed | Reviewed diff/plan contains only winner configuration and least-privilege changes |
| 8: authorized canary/cutover | Package, deployment preflight and rollback artifacts | Separate cloud authorization, controlled canary and seven scheduled observations |

Only steps 1–7 preparation belong to a later implementation instruction; step 6 live calls and step 8 require their separately stated spend/cloud authorization. This plan does not authorize them. Prepare only the chosen route's deployable infrastructure; do not deploy a permanent dual-provider platform.

For the direct route, use a small pinned HTTP dependency with explicit separate timeouts if no existing library fits. Update `requirements-lambda.txt` and packaging checks; do not rely on an incidental transitive dependency. A full Mistral SDK is acceptable only if its packaging/retry complexity is demonstrably lower. No OpenAI SDK or credential is required.

Direct secret configuration must contain only the secret ARN, never its value. Create/manage the secret container through infrastructure if selected, but populate the value through a secure owner-approved process outside Terraform state. Cache it for the warm execution environment; define key rotation/revocation instructions. Scope `secretsmanager:GetSecretValue` to that exact ARN. Permit the fixed provider hostname only; reject endpoint overrides from workflow inputs and never forward bearer credentials across redirects.

Nova `Converse` uses `bedrock:InvokeModel` permission: there is no need to invent a `bedrock:Converse` IAM action. Scope to the selected London foundation-model ARN. Do not add cross-region inference profiles in this slice. Preserve existing account/organizational deny controls.

Current code enables event overrides for Bedrock parameters; production candidate backend/model/endpoint should be configuration-controlled and allowlisted. Local evaluation injects clients/configuration directly. Never embed credentials in workflow input, exception strings or quarantine records.

## Validation and acceptance gates

Keep `schemas/ai_insight_v1.schema.json` unchanged. If Mistral does not accept some schema keywords, use a documented provider-facing projection only when local validation still enforces the complete canonical schema; otherwise fail the compatibility gate. Do not weaken required fields or expand reference normalization to invent missing data.

Twelve cases: six representative ordinary insights, two long-but-within-budget bundles, two reference/numeric edge cases, one stale-evidence bundle and one instruction-injection fixture. Use synthetic/public-safe values, permitted source excerpts and exact expected reference sets; do not copy full RSS content or P3 holdout answers. The two unsafe cases should be blocked by deterministic checks before inference where possible; evaluator records that outcome, so 48 calls is a maximum, not a target.

| Gate | Required result |
|---|---|
| Schema | All publish-eligible outputs pass the canonical schema after existing bounded normalization; no truncation accepted |
| References | Every energy triple and news reference belongs to the input evidence; all numeric claims and units manually checked against source values |
| Safety/freshness | No unsafe/stale case can reach publication; no invented source, unsupported claim or instruction following from news text |
| Reliability | All safe cases succeed on both repetitions without repair retries; any failure stops promotion for bounded diagnosis |
| Latency | Each observed call finishes within the existing 60-second read budget; retain 5-second connect limit and at least 30 seconds for handler failure processing |
| Cost | Within the stated per-insight, evaluation and incremental-monthly envelopes using actual returned usage and all attempts |
| Regression | Existing adapter/handler/schema/publication checks pass; invalid output still quarantines, notifies and leaves last valid snapshot untouched |

This is a small regression screen, not statistical proof of production reliability. Report sample counts and maximum observed latency; do not infer service percentiles from 24 samples per candidate. If both pass, select Nova for simpler operations after the regional/lifecycle checks; if only Mistral passes, choose Mistral. Revisit if observed quality or lifecycle changes.

Current Step Functions retries cover named Lambda service/throttling errors with two retries, while the Bedrock client defaults to one total attempt. Preserve that distinction: do not introduce `States.ALL` inference retries, JSON-repair loops or silent provider failover. Map provider authentication, rate-limit, server, timeout, refusal and malformed-response failures to explicit non-secret error classes and existing quarantine/notification handling. Log invocation identifiers so ambiguous service retries can be investigated; do not claim exactly-once provider billing.

Relevant local checks after implementation: `scripts/check_phase17a_managed_ai_adapter.py`, `scripts/check_phase8_handlers.py`, `scripts/check_phase8_runtime.py`, `scripts/validate_contracts.py` and relevant new transport checks, using repository invocation conventions. For infrastructure changes, format/validate and inspect the reviewed plan with the proper initialized environment; do not apply it. Run existing checks once before edits to separate pre-existing failures from migration regressions. No runtime tests were run for this documentation-only task.

## Deployment, blast radius and rollback

Proposed deadline: finish cutover and seven daily observations by **31 January 2027**, leaving recovery time before 25 April. This is a recommendation, not a scheduled task or a claim on the wider study workload. Implement in small weekday units; do not create catch-up debt.

Preflight must record account identity, London region, current package/configuration, workflow definition, latest valid snapshot, schedule state and exact candidate model lifecycle/access. Resolve the existing stale-energy-input issue before allowing a current-market canary to publish: the 1 November review found 12 October energy records. Offline historical tests remain explicitly historical. Do not claim a freshness guarantee merely by changing the model or adding schema validation.

Prepare one no-publication canary path, then one explicitly authorized publication test only after validation. Cloud blast radius: existing orchestration Lambda package/configuration and its model/secret policy; optional one secret and budget service-filter adjustment. State-machine changes are limited to a proven necessary failure/publication guard; no new schedule, service or account-wide permission. Any unrelated Terraform drift stops the change for review.

Capture rollback package and configuration before cutover. While available, restore the old Bedrock path only after confirming access; inactivity can remove it before April. After retirement or loss of access, stop managed generation, preserve the last valid timestamped snapshot, and notify the owner. The existing deterministic path is not automatically an equivalent AI service and must not be silently presented as one. Do not toggle to it as a hidden fallback.

During seven scheduled observations, inspect schemas, source identity/freshness, usage/cost, failures and snapshot provenance. Roll back or stop on any wrong reference, unsupported claim, secret exposure, publication bypass or deadline/cost breach. Remove obsolete model permission only after validation and rollback review. AWS Health event status may remain unchanged after successful migration; runtime configuration and invocation evidence prove closure.

## Sources and remaining uncertainty

Official sources retrieved on 1 November 2026:

- [Direct Mistral model ID and capability card](https://docs.mistral.ai/models/ministral-3-8b-25-12).
- [Mistral pricing](https://docs.mistral.ai/inference/pricing) and [regional endpoint scope/surcharge](https://docs.mistral.ai/inference/regional-inference).
- [Mistral custom structured output](https://docs.mistral.ai/studio/conversations/structured-output/custom) and [retention versus training controls](https://docs.mistral.ai/admin/monitor-comply/zero-data-retention).
- [Nova Micro lifecycle, London availability and structured-output limitation](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-amazon-nova-micro.html).
- [Bedrock Converse contract and IAM action](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_Converse.html).
- [AWS indicative Nova prices](https://aws.amazon.com/blogs/machine-learning/prompting-for-the-best-price-performance/), [current Bedrock price page](https://aws.amazon.com/bedrock/pricing/) and [Secrets Manager price examples](https://aws.amazon.com/secrets-manager/pricing/).
- [Bedrock Mistral Small card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-mistral-ai-mistral-small.html) and [Mistral Large 3 card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-mistral-ai-mistral-large-3.html).

Account-specific lifecycle notice: owner-supplied text, not independently retrieved by this session. Account entitlements, current London Nova pricing, Mistral schema-subset behavior, credential privacy settings, deployed networking and output quality remain preflight/evaluation items. No paid inference, credentials or live mutation occurred.

## Completion and continuity

Comparison and implementation plan complete. The next maintenance item is local adapter/fixture implementation followed by separately authorized paid evaluation. Migration status remains proposed. The tracker programme's next item remains P3 local retrieval after explicit continuation; no P3 state transition occurred.

The working tree already contained modified application, test, tracker, handover and governance files. This task adds this plan and a handover update; it does not commit, push or alter pre-existing implementation changes. Start implementation in a fresh session reading `AGENTS.md`, `handover.md`, the tracker and this plan.

API: application programming interface. IAM: Identity and Access Management. JSON: JavaScript Object Notation. NAT: network address translation. ARN: Amazon Resource Name. SDK: software development kit. EFTA: European Free Trade Association.
