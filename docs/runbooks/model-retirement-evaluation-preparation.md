# Model-retirement evaluation preparation

## 22 December 2026: direct Mistral screen stopped; Nova proposal pending

The corrected first-case retest passed. On the owner's instruction to run paid
retests and complete migration today, the remaining fixed screen was prepared
with an explicitly disclosed 21-total-attempt allowance, counting the original
failed diagnostic as well as twenty corrected outputs. The original $0.50
application ceiling and £5/month owner ceiling were retained. This was a scoped
interpretation of the current instruction, not a reservation reset.

Only six further calls ran, in two groups of three. Manual review of the second
group found a GBP/GWh instead of GBP/MWh price claim in case-03 repetition 2.
Stop was applied when discovered; the third output in that group had already
completed and was also counted/reviewed. Overall eight calls cost US$0.00242055
at returned-usage list rates; US$0.01632 reservations are retained. No more
Mistral calls may run automatically. The private review for screen attempt 5
fails, so reopening the screen cannot advance past it.

The new `retirement_screen.py`/`run_mistral_screen.py` has five offline control
tests. It binds both earlier journals, reserves durably, requires manual reviews
between groups, blocks a competing directory using a prior-run claim, and stops
on unknown/rejected output. No fixture or historical evidence was rewritten.

See `docs/evidence/mistral-migration-screen-20261222.json` for actual results.
The prepared `docs/planning/nova-migration-cutover-proposal-20261222.md` is now
the next decision. Nova is a separately proposed alternative, not a live fallback
or measured winner. Its paid screen, changed token-accounting policy, fresh-data
refresh and conditional AWS cutover require the owner's approval of that proposal.

## 22 December 2026: grounding correction and one-retest proposal

The first authorized call cost US$0.0002622 in computed list-rate token usage
and passed automatic checks, but manual review rejected unsupported stability
and absence-of-anomaly claims. That failed quality gate remains recorded.

The candidate-only prompt now requires comparison evidence or explicit
insufficiency, a neutral snapshot title, watch as an explained review flag,
and an uncalibrated-confidence limitation. The deployed baseline prompt,
canonical schema and frozen fixtures are unchanged. Offline request, tokenizer,
journal, recovery and adapter checks pass. These are not proof of real model
compliance; the next live result needs manual review.

One retest proposal is prepared privately at
`[private-artifact]`. It uses the same synthetic
case-01, local estimate 1,611 input tokens, maximum 1,600 output tokens and
US$0.002040 reservation at refreshed $0.15/million input/output rates. Request
SHA-256 is `829936cca96d21c136f9702350c5974195872f677f3765d4cac7cf9ee18d70e0`.

`prepare --previous-directory` links the retest to the closed original journal
and failed manual review. The original reservation is retained: one approved
retest would consume two attempts and US$0.004080 reserved in total. A durable
exclusive claim in the predecessor directory prevents another directory from
reusing that predecessor for competing retests. Crashes retain the claim for
manual diagnosis; never delete/reset it to retry. Only one predecessor and one
follow-up are supported here, not a generic resumable evaluation platform.

Preparation does not authorize a second inference. The owner must separately
approve exactly one retest before `run-first` is used on the retest directory.
Stop after the response and review numbers/units, all citations, synthetic/date
labels, insufficiency, title and risk/confidence limitations. If unsupported
claims persist, stop the direct candidate and propose a bounded AWS-native
alternative. No automatic repair, retry, remaining evaluation or deployment.
See `docs/evidence/mistral-grounding-correction-20261222.json`.

## 22 December 2026: first-call runner prepared

`scripts/run_mistral_first_call.py` now provides separate `prepare` and
`run-first` commands. Preparation reads no credential and performs no inference.
It pins case-01, the fixture manifest, canonical schema, complete request hash,
price-check date and official local tokenizer estimate to an owner-only directory
outside the repository. The proposal is not authorization.

The execution command requires explicit paid-call and global-processing flags,
an authorization identity and an actual account-privacy review reference. It
reads only the named existing process variable (default `MISTRAL_API_KEY`).
It reserves durably before dispatch, uses the existing process deadline, saves
validated output in a 0600 private file before journal reconciliation, and
stops after one attempt. A second invocation cannot recreate the journal. A
capture failure, interruption or uncertain outcome retains the reservation;
do not delete or move the journal to retry. Returned usage and manual review
are still required. This is not a production handler integration.

Use the isolated tokenizer environment and hash-pinned tokenizer described in
this runbook. The 22 December preparation used:

```sh
[private-artifact] \
  scripts/run_mistral_first_call.py prepare \
  --directory [private-artifact] \
  --tokenizer-file [private-artifact] \
  --price-checked-date 2026-12-22
```

The resulting request has a 1,351-input-token local estimate, a 1,600-output
cap and a $0.002040 reservation at refreshed $0.15/million input/output rates.
Actual hosted counts/schema support remain unverified. Private output capture
uses this directory; it is temporary, not a durable backup.

Offline checks: `scripts/check_mistral_first_call.py`, plus the existing recovery,
readiness and estimated-evaluation checks. The new checks cover reservation
ordering, capture permissions/failure, interruption, duplicate dispatch,
approval/binding checks and stale-price/private-directory rejection.

GitHub metadata checked as repository admin: zero repository secrets; only
`github-pages` environment exists, with no secrets or variables. No Mistral
credential variable is present in the current process or `.env.local`. GitHub
does not allow an existing secret value to be downloaded. A future Actions
runner could use a configured secret, but this public repository must not be
used to publish private capture artifacts or leak credentials through logs.
No Actions workflow was added or dispatched. Identify/provide credential access
and finish actual privacy/billing/model-access checks before requesting the
separate paid first-call authorization. Do not infer readiness from empty
metadata or public GA status. Continue in this chat, as previously requested.

**Current policy:** the owner-approved proportionate accounting update at the end
of this runbook supersedes historical exact-count and alternative-API next steps.
Direct 8B Chat Completions is the maintenance focus; paid evaluation is pending.

Status: local preparation only, 1 November 2026. No paid evaluation authorized.
Supports tracker baseline maintenance, SAP-C02 Domain 3 continuous improvement,
and inference cost governance. P3 remains pending explicit continuation.

Run from the repository root:

```sh
.venv/bin/python scripts/check_model_retirement_evaluation.py
```

The runner is an offline rehearsal with injected fake transports and socket
connections blocked by its tests. There is no live mode, credential discovery,
provider client creation, publication or cloud mutation. `rehearse()` returns a
sanitized in-memory report; the command runs assertions, not a model comparison.
All twelve hashed synthetic fixtures run twice against both adapters. Ten cases
are eligible: forty fake calls. Stale and injection cases produce eight blocked
records. Reference/schema checks remain in the adapters. Expected output is a
fixture oracle; actual model quality and numeric correctness are unmeasured.

## Controls implemented

- Maximum 48 dispatch attempts; every dispatch is reserved before invocation.
- Maximum 12,000 input and 1,600 output tokens. Reject booleans, fractions,
  negative and over-limit counts. No character-based token estimate is verified.
- Decimal arithmetic; positive finite candidate rates; maximum $0.50 reservation.
  Reserve the full 12,000/1,600 allowance even for smaller requests. All attempts
  retain their reservation, including successes. Unknown/rejected outcomes halt
  the entire screen with no retry or fallback. No concurrency or resume support.
- Sanitized records contain candidate, case hash, repetition, attempt, outcome,
  usage, elapsed time and costs; no output prose, prompt, key or error text.
  Manual numeric review remains pending even for validated output.
- Token evidence must bind the exact model and full serialized request hash to
  an explicitly verified provider counter or validated full-request tokenizer.
  Count every token-bearing role, schema and wrapper, not just prompt text.
  The evidence checker validates binding, not the truth of a supplied assertion.

The rehearsal uses **synthetic** 2,000/200 usage and **test-only** $0.165/million
rates for both candidates. Forty attempts reserve $0.089760; forty-eight reserve
$0.107712. Neither number is measured spend or a verified London price quote.

## Next bounded gate: live-readiness preparation

Before proposing paid execution, implement and validate provider-specific complete
request counting against the exact adapter request, including Mistral schema and
Nova wrappers. The existing adapter byte screen remains an additional local
screen, not verified token accounting. Wire `require_token_evidence` immediately
before reservation/dispatch; the synthetic rehearsal deliberately does not claim
that gate is satisfied. Do not reuse its test counters in a live runner.

Obtain current candidate lifecycle/access, London price evidence and direct-provider
privacy approval. Confirm Nova 5/60-second timeouts and one total SDK attempt.
Count any metering API calls separately if applicable. Review fixture coverage,
manual numeric/units checks and service failure stop rules. Obtain separate explicit
paid-evaluation authorization for the whole envelope before any inference.

A paid runner also needs durable append-before-dispatch reservations and an
exclusive run lock, or an explicitly controlled non-resumable execution procedure
that treats an interrupted run's entire envelope as consumed. This in-memory
ledger must not be presented as a restart-safe spend control. Socket timeouts
remain socket limits, not strict total wall-clock cancellation. No winner,
handler integration, infrastructure change or promotion is authorized here.

## Short live-readiness plan — 1 November 2026

Planning complete; all five execution gates below remain pending. This session
reviews local code and public documentation only. No account API, token-counting
request, credential discovery, paid inference or AWS change is part of this plan.

1. **Freeze the exact requests and prove counting.** Prepare one request builder
   per adapter so counting and dispatch consume the same immutable request.
   Bind model, complete serialized request hash, tokenizer/counter version and
   count in `TokenEvidence`; include role/chat framing and Mistral's JSON Schema.
   For Nova, establish exact-model London `CountTokens` support before choosing
   it; a generic API example does not prove support. For direct Mistral, establish
   the pinned model's tokenizer and server-side schema accounting; encoding the
   JSON wire body as ordinary text is not proof. If neither a supported counter
   nor a validated complete-request tokenizer is available, stop that route.
   Wire `require_token_evidence` before reservation and dispatch. Offline checks
   must reject changed schema/messages/model, missing framing, unverified counts
   and over-limit requests without invoking transport. Network counting requires
   its own approved data-sharing preflight; do not bootstrap verification through
   unapproved inference.
2. **Record dated provider evidence.** In a later bounded read-only preflight,
   verify workload identity, `eu-west-2`, exact model lifecycle/notices, quotas
   and existing permissions; record direct-provider workspace/model access and
   actual privacy settings without retrieving or printing key values. Confirm
   current standard uncached London Nova rates and direct Mistral endpoint rates;
   replace synthetic rates with a dated Decimal rate snapshot. Metadata access
   alone cannot prove inference entitlement; the first authorized inference must
   count toward the envelope and an access failure must halt. Obtain acceptance
   of global processing, retention and training settings separately. The current
   Mistral transport is pinned to `api.mistral.ai`: an EU-only requirement blocks
   it until a separately scoped endpoint change is tested. Never switch silently.
3. **Make reservations survive interruption.** Prefer a local exclusive run lock
   and durable append-before-dispatch journal: flush/fsync the reservation before
   sending; bind the authorization envelope, fixture/request hashes, rate snapshot,
   repetition and attempt ID. Across restarts retain every reservation, including
   unknown outcomes, and enforce the aggregate 48-attempt/$0.50 ceiling. Stop on
   corrupt/missing state or lock contention; a new run ID cannot reset authorized
   spend. Test concurrent startup and crashes before/after reservation and dispatch.
   Recovery is explicit review, never automatic replay of an ambiguous request.
4. **Bound elapsed time and review evidence.** Retain 5-second connect/60-second
   socket limits and one total SDK attempt; add an independent 60-second wall-clock
   supervisor around each inference, including connect/read. Test slow/trickling
   responses and interruption offline. Cancellation does not prove provider
   cancellation or prevent billing: retain the reservation, halt and send no
   replacement. Capture bounded response artifacts privately for manual numeric,
   unit and reference review, with hashes/sign-offs in sanitized results. Keep
   credentials, prompts, provider errors and response prose out of public evidence.
   Reconfirm stale/injection blocking and unchanged canonical validation.
5. **Review the readiness packet before requesting paid execution.** Require
   evidence for gates 1–4, reviewed fixture hashes, current prices, privacy
   acceptance, stop/recovery instructions and passing focused offline checks.
   Request a separate explicit authorization for at most 48 inference attempts,
   $0.50 reserved inference cost, 12,000 input/1,600 output tokens per attempt,
   no retries, no publication and no AWS mutations. Separately identify any
   preflight/metering charges; do not hide them outside the ceiling. Ten eligible
   fixtures imply at most forty inference attempts; eight unsafe/stale outcomes
   should be blocked locally. Unused allowance does not authorize extra cases.

Public documentation checked in this session supports the approach, not gate
closure: [Bedrock counting](https://docs.aws.amazon.com/bedrock/latest/userguide/count-tokens.html)
is model-specific and currently free; the
[Nova Micro card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-amazon-nova-micro.html)
lists Active and London in-region inference, without establishing account access
or counting support. [Mistral's tokenizer guide](https://github.com/mistralai/mistral-common/blob/main/docs/usage/tokenizers.md)
documents chat framing but does not prove exact API schema overhead.
[Regional inference](https://docs.mistral.ai/inference/regional-inference)
gives the global endpoint no location commitment;
[zero data retention](https://docs.mistral.ai/admin/monitor-comply/zero-data-retention)
and training opt-out are distinct controls. Current London pricing and private
account/workspace settings remain unverified.

Next maintenance item: gate 1 request/counting feasibility, followed by the
bounded provider preflight and local interruption controls. Implementation and
paid execution remain proposed. Tracker mapping: existing Lakehouse baseline
maintenance, Domain 3 continuous improvement and cost governance. Programme next
remains P3 local retrieval, pending explicit continuation; no P3 transition.

## Same-session feasibility result — 1 November 2026

The owner requested continuity in this session for migration review/archive.
The five gates above are the historical plan; this section records new evidence.

- London `GetFoundationModel` reports Nova Micro `ACTIVE` and `ON_DEMAND`.
  `GetFoundationModelAvailability` reports agreement, entitlement and region
  `AVAILABLE`, with authorization `AUTHORIZED`, for the verified workload identity.
- One free `CountTokens` probe used the complete synthetic case-01 request.
  The live response was `ValidationException`: the model does not support
  counting tokens. The prepared request SHA-256 is recorded in
  `../evidence/model-retirement-readiness-preflight-20261101.json`.
  No inference was used to test access. The exact 12,000-token gate stays open.
- The AWS regional price list, version `20261030160456`, gives London standard
  on-demand Nova Micro rates of **$0.049 input/$0.196 output per million**,
  effective 1 October 2026. These replace the earlier indicative $0.035/$0.14
  comparison, not the explicitly synthetic offline-test prices.
  [Regional price source](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonBedrock/current/eu-west-2/index.json).
- Both adapters now build immutable complete requests; a supplied prepared
  request must still match the current fixture/schema before transport.
  `attempt_prepared` checks count provenance/hash before reservation, dispatches
  the same prepared request and halts if returned input usage disagrees.
  `count_nova_request` has no fallback when unsupported. Its injected-counter
  success tests are synthetic and do not override the live unsupported result.
- Mistral's published model files and tokenizer documentation were inspected;
  no supported counter or verified direct-API schema/framing calculation was
  established. No tokenizer dependency, model weights or credentials were added.

**Proposed decision, not an implemented exception:** a Nova-first evaluation can
use a conservative full-context input reservation of 131,072 tokens plus 1,600
output tokens, instead of claiming a verified 12,000-token pre-dispatch cap.
AWS documents a 128K context window; this deliberately rounds upward and reserves
output separately. Keep the existing small byte screens and reject returned
input usage above 12,000 after a call; that rejection cannot undo billing.
At the verified London rates, reserve $0.006736128 per Nova attempt: twenty
eligible-case repetitions reserve $0.13472256; even 48 reserve $0.323334144.
This keeps the $0.50 inference ceiling but changes the hard pre-dispatch token
policy and narrows the evaluation to Nova first, so it requires owner acceptance.
It does not authorize paid inference or select a production winner.

Keeping the original exact-count policy instead leaves Nova blocked until a
supported counter or validated tokenizer is available. Conservatively reserving
both models' full contexts for all forty planned calls would require about
$0.92595456 at the current global Mistral and London Nova rates, exceeding the
original $0.50 ceiling; do not silently run that comparison. Direct-provider
privacy/access and schema accounting also remain open.

Local next step: retain the request/counting boundary, validate restart-safe spend
and interruption controls, and resolve the counting-policy decision here.
Paid evaluation, production integration and promotion remain pending. P3 remains
pending explicit continuation; this maintenance does not change its sequence.

### Local recovery controls implemented

`energy_market/retirement_journal.py` adds `EvaluationJournal` for the current
exact-count policy. It binds the authorization ID, fixture-manifest hash, rates
and limits to a fixed private directory; writes/fsyncs each reservation before
dispatch; and holds an exclusive OS lock for the run. Successful reservations
remain consumed. Reopening retains the aggregate attempts/cost; unknown outcomes,
missing/corrupt state, changed policy and duplicate case/model/repetition stop
execution. Creation is explicit/exclusive. Never delete the journal, use a new
directory or change the authorization ID to replenish the same authorized budget.
This is a local Unix/macOS helper, not a distributed or adversarial tamper-proof
ledger. No live runner or provider credential/client discovery was added.

`energy_market/retirement_deadline.py` supervises one picklable injected operation
in a spawned process, including startup/serialization in the 60-second budget.
It terminates a late worker, with up to two additional seconds for local teardown,
and sanitizes failures. Process termination does not guarantee remote cancellation
or eliminate charges. The journal must reserve before entering this boundary and
halt after timeout/interruption. Bounded temporary response files are private and
removed; durable manual output review artifacts remain a future evaluator task.

Run the additional focused offline checks from the repository root:

```sh
.venv/bin/python scripts/check_model_retirement_readiness.py
.venv/bin/python scripts/check_model_retirement_recovery.py
```

Eight request/counting tests and ten recovery/deadline tests pass. The tests use
synthetic counters/transports only, including the fake Nova counter success case;
the live Nova counter remains unsupported. Full-context reservation policy is
still proposed and is not implemented by the existing 12,000-token ledger.
Next gate: owner counting-policy decision, then the matching bounded evaluator
preparation in this same conversation. Paid inference and AWS changes still need
their separate authorization. P3 remains pending explicit continuation.

## CountTokens alternative screen — 1 November 2026

Owner direction: retain exact counting and investigate the next low-cost model
with capability appropriate to the Nova Micro task. This supersedes the pending
full-context-reservation proposal; that exception was not accepted or implemented.
The bounded screen supports baseline maintenance, cost governance and Domain 3.

**Next evaluation candidate: Claude Haiku 4.5**,
`anthropic.claude-haiku-4-5-20251001-v1:0`. London metadata reports `ACTIVE`.
A live, free Runtime `CountTokens` request over the complete synthetic case-01
prompt returned **1,495 input tokens**. The existing hard input/output caps remain
12,000/1,600. This is counter feasibility evidence, not inference or a quality
result. It is the lowest-priced working Runtime CountTokens candidate verified
in this bounded screen; it is not a claim of exhaustive catalog coverage.

| Screened model | Standard input/output USD per million | London Runtime CountTokens | Disposition |
|---|---:|---|---|
| Nova Micro | 0.049 / 0.196 | Unsupported, earlier probe | Excluded under exact-count requirement |
| Gemma 3 4B | 0.06 / 0.12 | Unsupported, live probe | Excluded |
| Nova Lite | 0.084 / 0.336 | Unsupported, live probe | Excluded |
| Nemotron Nano 9B v2 | 0.09 / 0.36 | Unsupported, live probe | Excluded |
| Qwen3 32B | 0.23 / 0.93 | Unsupported, live probe | Excluded |
| Claude Haiku 5.5, EU geography | 0.11 / 0.55 | Unsupported, live probe | Alternate Mantle counter unresolved in London |
| Claude Haiku 4.5, EU geography | 1.10 / 5.50 | Success: 1,495 | Candidate for bounded quality evaluation after route/access gates |

Claude 3 Haiku was also checked: London `GetFoundationModel` reports that the
version reached end of life. Do not migrate to it because its old price is lower.
Haiku 5.5 is cheaper than 4.5, but its counter is a different Mantle HTTP API;
one signed synthetic count-only request to the documented London endpoint
returned HTTP 404 `not_found_error`. This does not prove the counter unavailable
in every Region. No alternate Region, new credential or IAM permission was added.
See [AWS counting endpoints](https://docs.aws.amazon.com/bedrock/latest/userguide/count-tokens.html)
and [Haiku 5.5 endpoint-specific features](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-anthropic-claude-haiku-5-5.html).

Prices come from the AWS standard on-demand tables and their underlying public
datasets, not cache/batch/Reserved rates. Anthropic dataset publication:
12 October 2026. Twenty Haiku 4.5 calls reserve $0.44 at the maximum allowances;
twenty additional direct Mistral calls would reserve $0.04080, totaling $0.48080.
The forty-call arithmetic fits $0.50; it does not resolve Mistral's counting/privacy
gates or authorize spend. Forty-eight Haiku calls would exceed $0.50: the cost
ceiling must stop dispatch first. Actual per-accepted-insight cost still needs
measurement against the existing $0.01 production target.

Haiku 4.5 is a plausible capability candidate based on its published instruction,
reasoning and structured-output capabilities; parity for this insight task is
unproven. Run the same fixture/reference/numeric/latency gates before selection.
Do not transfer vendor coding benchmarks into claimed Lakehouse accuracy.

**Remaining adoption gates:** live metadata allows inference profiles only.
The existing `eu.anthropic.claude-haiku-4-5-20251001-v1:0` system profile is `ACTIVE`
and can route to Stockholm, Paris, Milan, London, Spain, Ireland and Frankfurt.
This is EU-geography routing including the UK, not London-only processing.
`GetFoundationModelAvailability` reports authorization `AUTHORIZED`, entitlement
and Region `AVAILABLE`, but agreement `NOT_AVAILABLE`. A successful count does not
close agreement/subscription or inference-permission gates. Do not accept an
agreement or invoke a model to test access without the separate authorization.

The [bounded migration plan](../planning/bedrock-retirement-bounded-migration-plan-20261101.md)
currently says, "Do not add cross-region inference profiles in this slice."
Prepare an owner-reviewable exception covering that existing system profile,
destination-model IAM/SCP checks, data geography, pricing/budget service coverage,
agreement handling and rollback before adopting Haiku. No new profile, service or
agreement is needed merely to inspect the current metadata.

Evidence: `../evidence/model-retirement-count-alternative-screen-20261101.json`.
[AWS Haiku 4.5 card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-anthropic-claude-haiku-4-5.html)
and [AWS pricing](https://aws.amazon.com/bedrock/pricing/) support the screen.
No runtime code or shortlist constants changed in this investigation. No paid
inference, model enablement, subscription, credential creation or AWS mutation.
Next maintenance step: decide the bounded EU-profile exception, then adapt/test
the local candidate and run free counts against its exact prepared requests.
Live quality evaluation and promotion remain pending; P3 remains pending explicit
continuation. Continue in this conversation as requested.

## Direct Mistral cost follow-up — 1 November 2026

The owner queried the Haiku price and requested lower-cost Mistral options.
Current [Mistral standard global API prices](https://docs.mistral.ai/inference/pricing)
confirm:

| Direct candidate | Input/output USD per million | Twenty calls at 12,000 input + 1,600 output each |
|---|---:|---:|
| `ministral-3b-2512` | 0.10 / 0.10 | $0.02720 (2.72 cents) |
| `ministral-8b-2512` | 0.15 / 0.15 | $0.04080 (4.08 cents) |
| Haiku 4.5 EU comparison | 1.10 / 5.50 | $0.44000 (44 cents) |

These are maximum-token arithmetic scenarios, not observed spend or permission
to call a model. Global direct Mistral does not commit to a processing location;
regional pricing and privacy acceptance remain separate. Production secret
storage/retrieval and other infrastructure costs are excluded from these token
figures. Local evaluation does not itself require a new AWS secret.

Recommendation: prioritise closing complete-request token accounting for the
existing direct 8B candidate before implementing Haiku's more expensive cross-
region route. The 3B model saves another $0.01360 across twenty maximum-token
calls, but its schema/reference/numeric quality is unmeasured and no adapter or
allowlist expansion for it has been implemented. Do not infer Nova-equivalent
task quality from model size or price. Both direct models remain subject to the
exact-count gate; the official tokenizer is a possible verification path, not
an already proven replacement for Bedrock CountTokens. No provider count endpoint
or validated direct-API schema/framing count has been established here.

Next maintenance item: bounded direct-Mistral tokenizer/request-accounting
feasibility, preserving the canonical schema and existing hard limits. The Haiku
counter result remains useful comparison evidence; its EU-profile exception is
unapproved and no paid comparison or promotion is authorized. Tracker mapping:
baseline maintenance, cost governance and Domain 3. P3 remains pending explicit
continuation; migration work stays in this conversation.

## Direct 8B tokenizer validation — 1 November 2026

The owner accepted direct 8B as the maintenance focus and confirmed that 3B was
evaluated earlier in 2026 and found inadequate. Treat 3B as excluded; do not
repeat its evaluation. A bounded search of current repository documentation and
available Git history did not locate the original quality report. This is an
owner-confirmed prior decision, not newly recovered benchmark evidence.

**Result: local chat tokenization validated; complete hosted-request accounting
remains unverified.** The real official tokenizer was executed offline, with
socket connections blocked; no fake token counts were used in this audit.

- Exact model: `ministral-8b-2512`; public tokenizer repository
  `mistralai/Ministral-3-8B-Instruct-2512`, revision
  `5b26027e7b19eeb4b7352e1fed3926375dd2cb4d`.
- `tekken.json` SHA-256:
  `600bb27946565481ecf51ba8aee252e49b9a68507866080ac9c30185bb312843`.
  Official `mistral-common==1.13.0` loads it as `InstructTokenizerV13`.
- All ten eligible hashed fixtures count **1,347–1,651 local chat input tokens**.
  Case 1 is 1,351: 1,348 prompt tokens plus three chat-framing tokens. The complete
  canonical schema embedded in the prompt is included. Stale/injection fixtures
  remain blocked before tokenization.
- The complete adapter request is parsed, and its separate
  `response_format.json_schema` survives parsing unchanged. However, replacing
  that schema or switching `response_format` to text produces identical token
  sequences. The pinned library's pre-v15 normalizer returns empty model settings.
  Moving/changing schema text inside the prompt does change tokenization.
- This proves local message/framing coverage, not hosted schema-expansion/billing
  equivalence. Mistral's [structured-output guide](https://docs.mistral.ai/studio/conversations/structured-output/custom)
  describes a schema-bearing system-prefix for its parse method. That wording
  does not establish the exact expansion of our raw HTTP request. Do not assume
  the separate schema is free or invent an overhead allowance.
- Audit-derived `TokenEvidence` is deliberately unverified and has an ineligible
  method name; attempting to use it for evaluation fails before reservation or
  dispatch. Existing production request/schema/validation and Lambda dependencies
  are unchanged.

Reproduce in a dedicated local Python 3.14 environment. Install only the audit
lock there, download only the pinned tokenizer file (no weights or credentials),
then run from the repository root:

```sh
python3 -m venv [private-artifact]
[private-artifact] -m pip install \
  -r tests/fixtures/model_retirement/tokenizer-audit-requirements.txt
curl -fsSL -o [private-artifact] \
  https://huggingface.co/mistralai/Ministral-3-8B-Instruct-2512/resolve/5b26027e7b19eeb4b7352e1fed3926375dd2cb4d/tekken.json
[private-artifact] \
  scripts/check_mistral_request_tokenizer.py \
  --tokenizer-file [private-artifact]
```

Eight focused tests pass: tokenizer/version pinning, complete schema parsing,
schema mutation, chat framing, Unicode/system roles, unknown-field rejection,
all twelve fixture outcomes and rejection of unverified spend evidence.
Sanitized counts/hashes are saved in
`../evidence/mistral-tokenizer-request-audit-20261101.json`. Temporary dependency
downloads used public PyPI/Hugging Face; the audit itself performs no network calls.

**Next maintenance step:** assess Mistral's documented provider counter,
`POST /v1/responses/input_tokens`. The current
[Responses API reference](https://docs.mistral.ai/api/endpoint/responses)
accepts model, input/instructions and `text.format` including JSON Schema, without
generating a response. It is a **public-preview, different request format**.
Verify exact 8B support, schema accounting, privacy/retention and counter pricing;
if adopted, count and dispatch the same stateless Responses request. Do not apply
its count to the current Chat Completions request on assumed equivalence.
No API/transport migration is implemented or live-tested by this tokenizer audit.
Existing provider access/privacy gates still apply before sending any fixture.

Tracker mapping: Lakehouse baseline maintenance, Domain 3 continuous improvement
and cost governance. Local audit complete; the full-request gate, paid evaluation
and promotion remain pending. No paid inference, credential discovery/creation,
AWS call or AWS change occurred. P3 remains pending explicit continuation; keep
the migration in this conversation as requested.

## Owner-approved proportionate accounting — 1 November 2026

The owner accepted local tokenizer counts as adequate for **cost estimation**.
Keep direct `ministral-8b-2512`, the existing Chat Completions adapter and full
canonical schema. Do not pursue Responses or Haiku solely to obtain exact counts.
Earlier exact-count gates and audit caveats remain valid as historical findings;
they no longer block this approved estimation path. No hosted-accounting claim
or production quality winner is implied. 3B remains excluded.

### Implemented local behavior

- `energy_market/mistral_tokenizer.py` produces a separate request-bound
  `TokenEstimate` using the pinned official tokenizer. It is never relabelled
  verified `TokenEvidence`. Unknown models/fields, changed request hashes and
  unreviewed tokenizer fingerprints are rejected before reservation.
- `attempt_estimated` reserves the full 12,000-input/1,600-output allowance,
  records the local estimate and headroom, then compares returned usage and cost.
  Input counts may differ from the estimate without rejection. Returned usage
  above reserved allowances or any unknown/rejected outcome halts the screen.
  Where valid usage is available, known cost is retained even after rejection.
- The journal pins `mistral_estimate_v1`, model, prices, fixture identity and limits.
  Estimates and returned usage/differences are durable; policy/price changes,
  duplicate slots, corrupt reconciliation or an interrupted unknown outcome fail
  closed. No reservation is refunded. Existing exact-count behavior stays intact.
- The new CLI is **offline only**: real local token estimates, fake adapter
  responses and fake returned usage, twenty supervised fake dispatches, and four
  repeated stale/injection blocks. Returned fake input deliberately exceeds each
  local estimate by 100 to prove reconciliation works. The first fake call's
  usage check is marked synthetic and cannot close the real first-call gate.

Run using the isolated audit environment and pinned tokenizer described above:

```sh
[private-artifact] \
  scripts/check_mistral_estimated_evaluation.py \
  --tokenizer-file [private-artifact]
```

Six new tests pass: real estimate/provenance, acceptable count differences,
reservation overruns, unknown usage, durable policy/reconciliation and the full
adapter/journal/deadline rehearsal. Evidence:
`../evidence/mistral-estimated-evaluation-rehearsal-20261101.json`.

### Reviewable paid-evaluation boundary

Proposed scope is direct 8B only: ten eligible cases twice, at most twenty
inference attempts. No 3B, Nova, Haiku, repair call or retry. At the verified
reference $0.15/$0.15 rate, retained reservations total **$0.04080**; the actual
local input estimates with every output at 1,600 total **$0.00903420**. Both
amounts are estimates/controls, not invoices. Refresh rates before paid use.
The existing $0.50 ceiling remains an application stop threshold.

For the first separately authorized call, retain the private validated output for
numeric/unit/reference review and record model/request/fixture identity, estimated
input, returned input/output, difference, latency and calculated usage cost. Compare
returned usage with the reserved allowances before dispatching another request;
stop on missing usage, any excess, failure or deadline breach. Keep all subsequent
reservations and checks. A schema/reference-valid response still needs manual
semantic review before promotion. Private durable output-review capture and a
credential-enabled runner remain pending; this CLI creates neither.

These reservations are conservative headroom, **not a guaranteed provider billing
cap or proof of a 12,000-token hosted pre-dispatch limit**. Rejected/unknown calls
may be charged; a cancellation cannot reclaim remote spend. Record uncertainty
and stop rather than replenish the same authorization through a new journal.

Next maintenance gate: provider account/key access, global-processing/privacy
acceptance and current model/price confirmation, followed by a separately
authorized first-call usage/quality reconciliation. No credential discovery,
paid inference, AWS call/change, handler integration, API migration or production
promotion occurred here. Local estimation preparation is implemented/offline
tested; live verification remains pending. Supports baseline maintenance,
Domain 3 continuous improvement and cost governance. P3 remains pending explicit
continuation; keep this migration in the same conversation.

## Provider access/privacy preflight — 1 November 2026

Public review is complete; **account-specific readiness is pending**. Evidence:
`../evidence/mistral-provider-access-privacy-preflight-20261101.json`.
No inference request, credential creation, agreement acceptance, provider setting
change or AWS call occurred. No key values or private account identifiers are saved.

The [official model card](https://docs.mistral.ai/models/ministral-3-8b-25-12)
still lists pinned `ministral-8b-2512` as GA with Chat Completions/Structured
Outputs and $0.15 per million input/output tokens. This confirms the public
reference price, not account access, credit, rate limits or schema acceptance.
The [lifecycle policy](https://docs.mistral.ai/inference/model-lifecycle) gives
GA models six months' deprecation notice; it does not guarantee a retirement date.
Retain the pinned ID rather than a moving alias; 3B remains excluded.

### Observed access boundary

- No Mistral key/token/workspace/organization variable is present in the current
  process. Of the five explicitly checked repository environment files, only
  `.env.local` exists and contains no Mistral variable name. Files were not sourced.
  This bounded check does not prove no key exists elsewhere.
- No relevant connected Mistral access tool was available. Opening the official
  console in the existing browser reached sign-in. No account-specific page or
  authenticated API metadata was available. Sign-in is left for the owner.
- Supply only the existing key's environment-variable name or secure-store
  location, never its value in chat. Do not create a key or change billing as an
  incidental part of this preflight. If none exists, record setup as pending.

### Privacy findings and decision still needed

The [API training control](https://help.mistral.ai/en/articles/455207-can-i-opt-out-of-my-input-or-output-data-being-used-for-training)
is in Admin Privacy under **Anonymous improvement data**. API and Chat/Vibe
training toggles are separate. Read the actual API setting before claiming
opt-out; no default or Chat setting is evidence of this account's API posture.

[ZDR](https://docs.mistral.ai/admin/monitor-comply/zero-data-retention) is a
separate retention control, available on paid plans after provider approval.
Stateless `/v1/chat/completions` is covered when enabled; Labs models are excluded.
Do not require a ZDR purchase/request just for synthetic fixtures, or claim ZDR
without an observed account setting. The owner's acceptance must reflect the
actual posture. No provider support request is authorized by this task.

The [public privacy policy](https://legal.mistral.ai/terms/privacy-policy/)
states rolling 30-day abuse-monitoring retention for API input/output unless ZDR
is active, with exceptions for other endpoints. Its scope excludes business
personal-data processing; actual account terms, plan and any contractual retention
remain unverified. Treat that statement as a public baseline, not an account
guarantee or legal assessment. The
[commercial terms](https://legal.mistral.ai/terms/commercial-terms-of-service/)
also distinguish product training settings, feedback and Labs/Preview exceptions.

The existing [global endpoint](https://docs.mistral.ai/inference/regional-inference)
has no specific inference-location commitment. EU/EFTA regional inference costs
1.1 times standard pricing; its model availability needs a separate metadata
check, and account/key/billing/usage metadata are not all regionalized. The
adapter remains pinned to the existing global host. Changing geography requires
a deliberate bounded adapter/rate update, not an environment override.

Only synthetic fixture bundles, the reviewed repository prompt and the full
canonical schema are proposed for inference. All twelve fixture hashes match;
all observed bundle URL hosts are `example.org`. Ten cases are eligible, while
stale/injection cases stay local. No RSS copy, P3 evidence/holdout or private
locators are included by the fixture provenance and bounded review. Nothing was
submitted to Mistral. Private response capture remains a local implementation gap.

### Next maintenance item and state

After owner sign-in/key location, read the actual API training/ZDR state and
billing readiness. Use only read-only model metadata on the agreed endpoint to
verify key access and pinned model availability. A metadata success still does
not prove inference, complete-schema acceptance or quality. Record only sanitized
status; keep credentials, account identifiers and provider error bodies private.

Then record owner acceptance of the synthetic-data/global-processing boundary
and observed privacy settings, or the requested bounded adjustment. Finish the
local credential-enabled runner/private review capture before a separately
authorized first call. Reconcile usage/cost and review output semantics before
another dispatch. Local estimation remains approved; exact counts/Responses are
not reopened. Supports baseline maintenance, Domain 3 and migration/cost
governance. Provider-ready/live-evaluation transitions remain pending; programme
next remains P3 local retrieval only after explicit continuation. Continue here.


## 22 December 2026: EU Large 4 revised-limit screen result

Owner approved 4096 total completion tokens, low reasoning, 20 synthetic calls.
The isolated screen stopped at call18: finish_reason length at4096 tokens.
First17 outputs passed schema, reference membership and manual evidence/units
review. Case10 decimal demand/negative price was not reached. Local stale and
unsafe-instruction fixtures were rejected without inference. No production
cutover is justified by this incomplete/failed screen.

Known screen usage costs $0.13791008 before tax/FX; retained reservations across
all evaluations $0.37882368. Preserve the halted records and do not refund the
unknown original Large4 call. Next is an alternative-candidate plan with a
non-reasoning Mistral mode or Sonnet, not an automatic limit increase.

Evidence: docs/evidence/mistral-large4-eu-4096-screen-20261222.json. This is
baseline migration and operational/cost governance evidence; P3 remains pending.
