# Small 4 integration readiness — 22 December 2026

The corrected synthetic screen passed20/20. Select `mistral-small-2603` with
explicit `reasoning_effort=none` on `api.eu.mistral.ai` for local integration
preparation. This maintains the existing baseline and its retirement migration;
P3 remains pending. No production deployment is authorized by this test result.

Keep the canonical schema, candidate evidence-sufficiency policy, deterministic
reference and price-unit validation, explicit summary completeness instruction,
and source-derived time-window bounds. Freeze request bytes before dispatch,
reserve durably, capture usage before rejecting output, and do not retry unknown
or invalid results. Production must preserve existing error/quarantine paths.
The tested configuration has max_tokens4096, temperature0.2, 5-second connection,
55-second read and60-second wall-clock boundaries, without redirects or fallback.

Next ordered maintenance unit is a local integration/rollback package:

1. Inspect current deployed baseline and local dirty state; isolate the EU direct
   adapter from the previous Nova-only route. Keep workflow/endpoint/model
   overrides prohibited and preserve unrelated work.
2. Prepare secret-reference, least-privilege IAM, EU endpoint/model configuration,
   packaging and deployment diff; never commit or print the owner's credential.
   Confirm current provider training/privacy and real-data EU processing scope.
   Synthetic processing approval alone is not real-data approval.
3. Resolve the stale input date and prepare a reviewed current-data bundle using
   separately authorized refresh scope; do not infer freshness from export time.
4. Run focused offline handler/error/reference/freshness/configuration checks;
   prepare rollback and private canary procedure before proposing live changes.
5. Obtain the necessary explicit live-change/current-data and extra evaluation
   reservation decision before a paid canary. Then review a private canary before
   enabling public publication or the scheduled production route.

The original evaluation ceiling is USD0.50. All retained reservations are now
USD0.49590768; headroom USD0.00409232 is below another full USD0.00468336 call.
Do not refund earlier reservations, change counting policy or reset journals to
make room. A canary needs an explicit revised evaluation ceiling. Monthly GBP5
including fees remains a separate unchanged requirement; supporting secret,
Lambda/workflow/logging/FX/tax costs still need accounting before cutover.

The screen cost was USD0.01216446 by returned usage and checked EU list rates,
not a settled invoice. Synthetic cases have one energy observation and limited
news variety; they do not verify real-feed quality, multi-record behavior,
network failure recovery, general injection robustness or production latency.
Some model confidence values reached0.95; notes explicitly label them
uncalibrated. Do not interpret those values as measured accuracy or safety.

Evidence: docs/evidence/mistral-small4-corrected-screen-20261222.json. No AWS
resources, production Lambda, schedule or public artifacts were changed.


Local integration package is now prepared; see
`docs/runbooks/mistral-small4-cutover-20261222.md` and
`docs/evidence/mistral-small4-integration-package-20261222.json`. Linux runtime
validation and live-readiness gates remain pending. No deployment or paid call
was made during package preparation.

Linux container validation is now complete. Owner selected weekly refresh and
AI within GBP5/month; next local work follows
`docs/planning/mistral-small4-weekly-live-readiness-20261222.md`. Earlier daily
assumptions do not authorize keeping a daily model trigger after cutover.
