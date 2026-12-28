# Weekly Small4 scheduled observation, spend review and commit

## 28 December final publication decision

The scheduled and repaired publication gates passed. A one-off owner
exception allows technical closure, commit and push while actual expenditure
is reconciled separately. Older sequencing notes below record the original
plan. They do not supersede this exception. Production configuration, billing
details and private recovery identifiers are excluded from the public change.
The candidate manifest describes local preparation before redaction and does
not certify final file hashes. No further inference or cloud work is implied.

## Original plan

Prepared22December2026. Owner authorized this exact sequence: first scheduled
observation, actual spend review, then repository commit. No push requested.
Supports tracker Lakehouse baseline reliability, migration and cost governance;
P3 remains unchanged. The observation/commit transition is pending, not complete.

## Current evidence and timing

- Today is22December. First post-cutover weekly execution is expected Monday
 28December at07:30UTC. Today's two successful full-chain runs were manual;
  they do not prove scheduled invocation. Rule is ENABLED with
 `cron(30 7 ? * MON *)`; separate daily-ingestion rule remains DISABLED.
- Observation task is saved for28December morning, followed by bounded daily
  checks through1January if evidence is not ready. Local repository/computer and
  AWS authentication must be available. Saved task environment metadata did not
  confirm an attached executor; task creation does not prove future access.
  Missing access is a blocker, never a successful observation or commit.
- AWS Cost Explorer baseline is recorded in
 `docs/evidence/weekly-small4-observation-baseline-20261222.json`. Its whole-account
  month-to-date figure is not this workflow's attributed cost, and every day is
  estimated. Do not charge unrelated domain/tax/shared-service costs to theGBP5
  workflow ceiling or infer final spend from a token estimate.
- Cost Explorer updates at least every24hours; upstream postings can take longer:
  https://docs.aws.amazon.com/cost-management/latest/userguide/ce-what-is.html
- Completion-step model estimates totalUSD0.004012635 before tax/FX/fees; these
  omit earlier evaluation activity and are not provider invoices. Evaluation
  reservations remainUSD0.52400784 againstUSD0.55 and must not be reset/refunded.

## Observation gate

Read AGENTS.md, controlling tracker and current handover. Use read-only AWS
queries in account[workload-account],eu-west-2. Do not force the schedule, start a
manual run, deploy, remove rollback permissions or make extra provider calls.

Find the first execution after28December07:30UTC of state machine
`energy-market-ai-insight-orchestration`. Correlate EventBridge rule invocation
and failure metrics, target configuration and available CloudTrail events with
execution timing. Clearly distinguish verified identity from timing inference.
Require successful refresh, Glue/Athena export, bundle, model and publication.
Record job IDs/durations, model returned token usage and source date. Confirm
ITSDO complete46/48/50-period coverage, explicit daily-peak transmission label,
complete raw price coverage and immutable separate source provenance. Validate
CloudFront snapshot schema and values; cached old public output is not a pass.
Missing run, failure, missing provenance or stale/inaccurate publication blocks
completion. Report any fix needed separately rather than silently retrying.

## Spend gate

Read AWS Cost Explorer after postings catch up. Bound API requests (they can
incur charges); reuse saved data and preserve scope/currency/date/Estimated flags.
Separate initial cutover/diagnostic costs from recurring scheduled operation.
Use execution usage/Glue runtime/logged model tokens to explain attribution;
label shared-service estimates and residual uncertainty explicitly. Retrieve
Mistral billed usage if accessible through an existing authenticated session or
supported billing interface; never print API keys or assume an inference key
provides billing entitlement. If unavailable, record provider billing pending;
never label token arithmetic actual invoiced GBP spend including fees.
Assess five-run-month recurring costs againstGBP5/month, distinguishing a
planning estimate from posted charges. If critical billing evidence is absent,
leave that gate pending and recheck on a later bounded follow-up.

## Commit gate

Only after observation and spend review are sufficiently evidenced:

1. Inspect current Git status, staged content and file changes. Candidate list
   is `docs/planning/weekly-small4-commit-candidates-20261222.json`; stored hashes
   detect drift but are not permission to stage whole mixed files. Include this
   plan, manifest, baseline and subsequent observation/spend evidence as related
   artifacts. Keep historical evidence explicit about the code/version tested.
2. Include migration/demand code, dependency fixtures, focused tests, Terraform
   migration flags/scoped policies, relevant planning/runbooks/evidence and only
   related handover additions. Inspect candidates for source dependencies and
   confidential content; report secret-scan findings by path/type, never values.
3. `infra/terraform/lakehouse/lambda.tf` contains an unrelated initial
   `entsoe_credentials` check. Leave it unstaged while staging only AI hunks.
   Handover contains earlier unrelated additions; selectively stage related
   sections. Do not include ENTSO-E ingest/test/docs, editor instructions/settings,
   dashboard UI/data, governance-study changes, tracker edits or diagrams merely
   because the checkout is dirty. Preserve any new owner changes at follow-up.
4. Run appropriate local offline checks (weekly refresh/runtime, legacy handler
   and managed adapter, package checks and Terraform fmt/validate as applicable).
   Do not run paid evaluation/inference scripts as tests. Review staged diff,
   diff-check and staged secret scan. Commit only scoped changes with a message
   explaining weekly EU Small4 migration and validated ITSDO demand restoration.
   Never `git add .`, discard unrelated work, reset the owner's index or push.
5. Record commit hash and remaining dirty status in the report. Once complete,
   pause remaining checks to avoid duplicate commits. Next tracker action is
   review temporary Bedrock rollback permission retirement with a short scoped
   plan; removal is not authorized by this observation/commit instruction.

No commit has occurred yet. The index was empty at preparation. Existing dirty
work is preserved. Follow-up should re-evaluate scope against the tracker rather
than treat this plan as authorization for a new AI expansion or P3.


## Subsequent visible-dashboard repair

Include the reviewed changes in `dashboard-ui/src/App.tsx` and
`dashboard-ui/vite.config.ts` plus
`docs/evidence/dashboard-weekly-source-connection-20261222.json` and
`docs/evidence/cloudfront-refresh-20261222.json` in the eventual scoped commit.
These two source files were clean before the22December repair. Keep the existing
unrelated `dashboard-ui/public/dashboard-data.json` modifications excluded.
The live page is now wired to the weekly snapshot; observation must verify both
JSON and the UI's correct endpoint rather than JSON freshness alone.

The owner's subsequent text-heavy-layout correction also includes
`dashboard-ui/src/styles.css` and
`docs/evidence/dashboard-compact-overview-20261222.json`. Include these related
changes in the later scoped commit. Keep dated chart data distinct from weekly
ITSDO; do not describe component rendering as visual browser verification.


## Power intraday demand chart continuation

Owner clarified demand MW alongside electricity prices and authorized this view.
Include `dashboard-ui/src/PowerDayChart.tsx`,
`dashboard-ui/scripts/check-power-day-chart.mjs`, `scripts/check_power_profile.py`,
`docs/evidence/intraday-price-volume-source-review-20261222.json` and
`docs/evidence/power-intraday-demand-chart-20261222.json`, plus related modifications
in already scoped App/styles/Vite, weekly_refresh and publisher. New live hash is
0YhjKzNXVtkHbaDrjsyZRku9ylei5tXBuw3J10bJimA=. No model inference in publication-only
check; copied token usage in reused state must not be counted again as new usage.
Observe public power_profile_v1.json source-date/48(orDST46/50) alignment with
weekly canonical input, selected interval values, electricity units and separate
gas context. Chart is refreshed weekly for the prior complete day; do not claim
continuous daily history or daily ingestion is enabled. Profile adds small S3
reads/writes within existing publisher; no extra Glue/model service.


## Preferred public domain continuation

Owner selected https://energy.mixidility.com/. Include README.md,
infra/terraform/lakehouse/cloudfront.tf,
infra/terraform/lakehouse/dashboard_domain.tf, custom-domain fields and existing
bucket/CloudFront enablement flags in the example overlay,
docs/runbooks/dashboard-custom-domain.md and
 docs/evidence/dashboard-energy-domain-20261222.json in the eventual scoped commit.
The A/AAAA records were imported into existing Terraform state; ACM is an existing
ARN reference, with its DNS-validation CNAME kept for renewal. Do not re-create
analytics records or remove unrelated certificates. Observe the first scheduled
power profile/snapshot using the preferred host as well as the default endpoint.


## Seven-day moving average continuation

Owner requested separate7day price/demand curves. Include
`dashboard-ui/src/PowerTrends.tsx`, `dashboard-ui/scripts/check-power-trends.mjs`,
`scripts/check_power_trends.py`,
`docs/evidence/power-seven-day-moving-averages-20261222.json` and related already
scoped publisher/weekly_refresh/App/styles/Vite/runbook/handover changes. Live
Lambda hash SLDZPVfXDAiJs9jTdVwNG84JX/2U9WqkwsfiYlFMzhs=. Observe public
power_trends_v1.json:14calendar days,complete daily settlement inputs,first6MA
null then7day arithmetic,metric-specific gaps,weekly/source date correctness.
Demand is dailymean ITSDO MW,not peak or traded volume. Reused publication token
fields are historical,not new inference cost. No model/Glue run added here.


## 28 December observation outcome — gate pending

Scheduled rule invocation is directly proved by CloudTrail and EventBridge;
all seven states succeeded. Current27December raw prices/ITSDO48/48 and
private source/insight values validated, including profile and14day trend replay.
Both public hosts return byte-identical run copies, but public energy citations
point to the legacy12October dashboard and live quality text still says local
demo. These are publication blockers; no commit or deployment.

Read `docs/evidence/weekly-small4-observation-20261228.json` for exact execution,
job/query IDs, metrics, model/cost and local validation. Existing evaluation
reservations remainUSD0.52400784; scheduled returned-token estimateUSD0.000861795
is recurring, not a refund of evaluation spend. Mistral provider usage and
credit state observed; December consumption invoice unavailable. AWS whole-account
CE remains estimated and current-day Glue/Athena charges not posted. GBP5 actual
monthly compliance is unproven. No index changes. Next: owner-authorized scoped
public citation/quality repair plan, bounded later spend review, then safe scoped
commit if cleared. Do not repeat the observed run, remove rollback permissions
or advance P3.

## 28 December repair follow-up — local validation complete

The separate local repair passed offline replay. The original observation and
spend findings remain in force. See the repair evidence in
`docs/evidence/weekly-small4-publication-repair-20261228.json` and the release,
acceptance and rollback checklist in `docs/runbooks/weekly-small4-operations.md`.
Next is a separately authorised publication-only release and live acceptance.
Recheck attributed spend when posted. Only then review a scoped commit. No
workflow rerun, paid inference, push, rollback permission removal or P3 change.

At commit review include the repaired weekly publisher, public source handling,
article labels, chart checks, `scripts/check_weekly_publication.py`,
`dashboard-ui/scripts/check-weekly-publication.mjs`, related tests and evidence.
Reconcile drift against the original candidate manifest, including the locally
cached two upstream commits. Preserve unrelated hunks and exclude all private
captures, ZIPs, builds and local candidate output. No staging has occurred.

## 28 December production acceptance — publication gate passed

Owner authorised the scoped release and live acceptance. Both hosts now serve
the repaired snapshot and interface. The scheduled run and original artifacts
were preserved. See `docs/evidence/weekly-small4-publication-release-20261228.json`
for version IDs, hashes, validation and rollback. Include this evidence in
the eventual scoped review. Earlier pending publication entries are historical.

Next is the bounded spend review when postings advance. Count the scheduled
call once. Recovery made no model call. Keep the GBP 5/month and fee check
open. Commit remains blocked pending spend evidence and scoped Git review.
Do not repeat the release, rerun the workflow, push, retire Bedrock permissions
or advance P3.

## 28 December 21:11 UTC — spend review remains open

The single usage-type query returned unchanged estimated daily account costs.
London Lambda usage of 4.3925 GB-seconds cannot cover 95.41 GB-seconds from
the eight logged invocations. Glue only shows catalogue activity. Athena and
Step Functions entries are absent. See
`docs/evidence/weekly-small4-spend-review-20261228.json` for the arithmetic,
Mistral billing observations, source scopes and remaining evidence gaps.

### Next billing check

1. Wait for a later billing cycle, 29 December or later. Reuse existing
   evidence first. If a new query is needed, group the 28 December daily
   UnblendedCost and UsageQuantity by SERVICE and USAGE_TYPE in one request.
   Preserve Estimated, date, units, currency and any pagination limitation.
2. Compare London Glue compute with 261 DPU-seconds and Lambda with 95.41
   GB-seconds. Check Athena and workflow usage separately. Reaching these
   quantities alone does not identify the workload. Attribute from execution
   and usage records, keeping shared costs and any free allowances explicit.
3. Reconcile the provider's billable request against its consumption ledger
   or equivalent evidence. Do not count the EUR 10 credit purchase as recurring
   cost. Evidence the conversion, tax and fee basis without storing personal
   billing documents in Git. Keep manual activity, the release and diagnostics
   separate. Retain the USD 0.52400784 evaluation reservation.
4. Record a pass or pending decision against GBP 5/month including fees.
   If evidence is missing, do not stage or commit. The previous follow-up
   task is disabled. No schedule was created or changed in this review.
