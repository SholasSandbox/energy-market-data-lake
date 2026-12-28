# Mistral API migration investigation — 1 November 2026

## Scope and recommendation

Research only: maintain the existing scheduled AI baseline and assess lifecycle,
migration and cost. This supports the controlling readiness tracker's baseline
maintenance allowance, Energy Data Lakehouse case study, AWS governance/cost
controls and SAP-C02 Domain 3 continuous improvement. It does not select a model
for the separate P3 retrieval workstream or authorize cloud changes.

Recommendation: plan migration away from the retiring Bedrock model. The
owner supplied the full account-specific AWS Health notice on 1 November;
it explicitly names the configured model and resolves the retirement question.
Direct Mistral is a viable candidate. Compare it with an Active Bedrock
alternative before choosing the lower-risk path. Cost savings alone are small
at daily volume, but continuity now independently requires migration.

## Confirmed retirement notice and conflicting public catalog

The configured Bedrock model is `mistral.ministral-3-8b-instruct` in
`eu-west-2`. The owner-supplied AWS Health notice for the lakehouse account
explicitly lists this ID, along with Ministral 3 3B and 14B, GLM 5 and Kimi K2.5.
It states:

- Legacy begins: 25 October 2026.
- End of life: 25 April 2027; requests to these IDs will fail.
- Access may be removed earlier for accounts with no recent usage.
- No further quota increases will be granted for Legacy models.
- Account-specific affected entities reflect usage during the last 30 days.
- Planned Lifecycle Event resource status does not dynamically clear after
  remediation; an unchanged notification is not proof migration failed.

Evidence provenance: the full notice was pasted by the repository owner; no
independent live Health retrieval succeeded in this investigation. Event type:
`AWS_BEDROCK_PLANNED_LIFECYCLE_EVENT`; event ID suffix:
`e1f7b3c7993fda99669b7b32a0151b6d52f33e17a9a646a9fad204a0fafd4df0`.
The notification metadata gives 25 April 2027 at 07:00 GMT as its start time.
Use the notice's stated retirement date as the deadline and migrate before it.

The public AWS model card retrieved during research says Active and EOL N/A.
That conflicts with this specific lifecycle notice; it must not be used to
dismiss the announced retirement. A read-only regional GetFoundationModel
request failed to connect, so regional metadata remains independently
unverified. Amazon Q's earlier eight-model catalog list omitted the affected
Ministral family and did not resolve this particular Health event.

Mistral's own catalog lists `ministral-8b-2512` (Ministral 3 8B) as generally
available. This is the closest direct-API candidate, not a claim of identical
serving behavior. Provider lifecycles differ. General Availability retirement
notice is six months under Mistral's published policy; pin the version rather
than a moving `latest` alias and recheck availability before implementation.

## Price comparison

Standard uncached text inference, USD per million tokens, retrieved on
1 November 2026; taxes and infrastructure excluded.

| Route/model | Input | Output |
|---|---:|---:|
| Bedrock London, current Ministral 3 8B | $0.23 | $0.23 |
| Direct Mistral, Ministral 3 8B | $0.15 | $0.15 |
| Direct Mistral, Ministral 3 3B | $0.10 | $0.10 |
| Direct Mistral, Ministral 3 14B | $0.20 | $0.20 |
| Direct Mistral, Mistral Small 4 | $0.15 | $0.60 |

The direct 8B rate is 34.8% below Bedrock London. The historical Phase 17N
invocation recorded 5,260 input and 663 output tokens (5,923 total):

| Assumed volume with that same token profile | Bedrock London 8B | Direct Mistral 8B | Savings |
|---|---:|---:|---:|
| One invocation | $0.00136229 | $0.00088845 | $0.00047384 |
| 30 invocations | $0.04086870 | $0.02665350 | $0.01421520 |
| 10,000 invocations | $13.6229 | $8.8845 | $4.7384 |

These are arithmetic scenarios using historical measured tokens, not a current
monthly bill or a guarantee that direct Mistral tokenizes identically. The
October prompt now includes the full schema; current inputs and retries may
increase usage. Formula: `(input_tokens * input_rate + output_tokens *
output_rate) / 1_000_000`, multiplied by actual attempts.

Direct Mistral remains competitive within the compared compact-model options.
Quality-adjusted cost must include schema failures and retries; a larger model
can be cheaper per successful answer. No broad market benchmark or live model
quality comparison was performed.

Total cost must include secret storage/retrieval, Lambda duration, logs,
network transfer and any new egress infrastructure. Avoid adding a NAT gateway
solely for this workload. Direct-provider spending is outside AWS Budgets and
requires its own alerts and application request/token limits. Budget alerts
are not hard spending caps. No secret pricing or networking change was assumed
free.

## Repository integration and bounded migration plan

Current `energy_market/managed_ai.py` builds Mistral chat messages, calls
Bedrock Runtime `invoke_model`, and parses a Bedrock body containing choices.
Terraform wires Bedrock-specific variables and model-scoped invocation
permissions. Existing response extraction understands string message content,
but a direct HTTP/SDK response needs a separate transport boundary.

If implementation is requested:

1. Preserve the supplied lifecycle notice and obtain affected-entity details
   when accessible. Retirement is established for migration planning; verify
   candidate availability in the intended account/region before selection.
2. Add an explicit inference-backend choice separate from the model family.
   Retain Bedrock as the default during evaluation. Add a small direct adapter
   for `POST https://api.mistral.ai/v1/chat/completions`, pinned to
   `ministral-8b-2512`, using bearer authentication and the existing prompt.
   No agents, conversations or framework migration is needed.
3. Reuse the `ai_insight_v1` JSON Schema as `response_format: json_schema`
   after verifying its supported subset. Preserve strict local validation,
   reference identity checks, quarantine, notification and publication gates.
   JSON validity alone does not establish evidence correctness.
4. Use a dedicated Mistral workspace/key, store it in an approved secret store,
   and grant only the required secret-read permission to the execution role.
   Do not put a key in Terraform variables/state, source, logs or workflow
   payloads. Verify training preferences, retention and processing location;
   zero data retention is a separately approved feature, not an assumption.
5. Add bounded connection/read timeouts and coordinated retry limits across
   client and workflow. Handle rate limits, server failures, authentication
   failures, truncation and malformed responses explicitly. Preserve usage,
   requested/returned model, finish reason, latency and request ID without
   logging prompts/secrets. Limit inputs as well as the existing 1,600-token
   output budget. A timeout may still have incurred provider charges.
6. Run local contract tests with fake responses: valid output, missing metric,
   invalid reference, truncation, timeout, rate limit and exhausted retries.
   Compare public-safe historical inputs across candidates in a separately
   authorized, spend-capped live evaluation. Do not reuse P3 holdout labels as
   generation inputs or imply this closes P3.
7. Before any cloud change, produce a narrow change plan covering IAM,
   networking, cost, packaging, rollback and acceptance gates. Canary without
   public publication; require schema compliance, correct references, unchanged
   failure gating, acceptable latency and measured cost per accepted output.
   Roll back to Bedrock only while it remains available; otherwise preserve
   the last valid snapshot and clearly report inference unavailability.

Migration does not fix stale market evidence. The separate 1 November failure
review identifies energy records dated 12 October; freshness remains an
independent publication-quality issue.

## Sources and evidence

- [AWS model card and exact model ID](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-mistral-ai-ministral-3-8b.html)
- [AWS model lifecycle](https://docs.aws.amazon.com/bedrock/latest/userguide/model-lifecycle.html)
- [AWS Bedrock prices, London Mistral table](https://aws.amazon.com/bedrock/pricing/)
- [Mistral model card](https://docs.mistral.ai/models/ministral-3-8b-25-12)
- [Mistral prices](https://docs.mistral.ai/inference/pricing)
- [Mistral lifecycle policy](https://docs.mistral.ai/inference/model-lifecycle)
- [Mistral chat API](https://docs.mistral.ai/api)
- [Mistral structured outputs](https://docs.mistral.ai/studio/conversations/structured-output/custom)
- [Mistral retention controls](https://docs.mistral.ai/admin/monitor-comply/zero-data-retention)
- Local measured usage: `docs/evidence/phase17n-mistral-sixth-live-invocation-metadata-20260528.json`.
- Local operational limitations: `docs/evidence/ai-orchestration-failure-review-20261101.md`.

## Completion and continuity

Investigation complete; migration remains proposed. No application changes,
credentials, paid inference, deployment, commit or push. Pre-existing modified
and untracked files were preserved. Next maintenance step: prepare the bounded migration/evaluation plan,
including direct Mistral versus an Active Bedrock alternative. Lifecycle
assessment has transitioned from unresolved to retirement confirmed by the
owner-supplied notice; implementation and deployment remain pending. The tracker programme's next item remains P3 local retrieval
after explicit continuation; that transition is pending.

API: application programming interface. IAM: Identity and Access Management.
JSON: JavaScript Object Notation. NAT: network address translation.
EOL: end of life. SDK: software development kit.
