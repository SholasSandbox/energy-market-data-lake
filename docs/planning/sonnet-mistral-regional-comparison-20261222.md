# Regional replacement comparison — 22 December 2026

Scope: existing baseline retirement migration and cost/data governance; P3 remains pending.

| Candidate | Route | USD / million input | USD / million output | 31 capped daily calls |
|---|---|---:|---:|---:|
| Claude Sonnet 4.6 | Bedrock London, regional rate card | 3.30 | 16.50 | $2.046 |
| Mistral Large 4 | Mistral EU endpoint, 10% surcharge included | 0.77 | 2.31 | $0.401016 |

Calculations assume 12,000 input and 1,600 total billable output tokens per call,
no retries, standard tier, no caching. Excludes tax, currency conversion and
supporting AWS services. These are prospective limits, not measured production
usage or a GBP5 invoice guarantee. Exact model-specific token accounting and
reasoning/output billing need validation before dispatch.

Sonnet's current account blocker is an absent Anthropic first-use submission:
GetUseCaseForModelAccess returns ResourceNotFoundException. Agreement availability
is NOT_AVAILABLE; authorization, entitlement and region are available. No form,
agreement, subscription or IAM change was submitted. The live agreement-offer
rate card supplies the regional prices above, labeled Regional CRIS, rather than
the cheaper global rates. Use the regional route only; do not silently fall back.

Authenticated GET /v1/models at api.eu.mistral.ai lists mistral-large-4-0 and
aliases. Public model documentation lists structured outputs and a 1M context.
This establishes catalog availability, not paid entitlement, schema acceptance,
latency or energy-task accuracy. No inference ran. Large 4 is not listed in the
London Bedrock catalog checked today, so this route requires an external API,
secret integration and deliberate EU endpoint configuration.

Prefer evaluating Mistral Large 4 first in response to the owner's preference.
The previous failed model was Ministral 8B; its failure is not evidence that
Large 4 fails or passes. Preserve its stopped journals unchanged. Sonnet remains
a fallback if Large 4 fails the exact-schema and manual grounding/unit tests.

Mistral documents EU/EFTA inference processing, not regional handling of all
account, billing, keys and analytics metadata. This is not a verified sovereign
cloud deployment. Existing owner privacy attestation has not been independently
reverified. Production approval must explicitly cover the chosen regional route.

Next maintenance item: prepare EU candidate-specific schema/token accounting and
a bounded evaluation packet. Migration remains pending; no production cutover.

Sources: [Mistral model](https://docs.mistral.ai/models/mistral-large-4-0),
[pricing](https://docs.mistral.ai/inference/pricing),
[regional scope](https://docs.mistral.ai/inference/regional-inference),
[Sonnet access procedure](https://docs.aws.amazon.com/bedrock/latest/userguide/model-access.html).
Live evidence: docs/evidence/sonnet-mistral-regional-preflight-20261222.json.
