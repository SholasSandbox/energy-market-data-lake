# Weekly GB refresh and EU Small4 operations

**Updated 28 December 2026.** The first scheduled execution succeeded and
the publication repair was deployed and accepted separately. Monday 07:30 UTC
trigger enabled. No manual rerun. Next scheduled run 4 January 2027.
Snapshot: https://d28yo76if4k3l1.cloudfront.net/dashboard_snapshot_v1.json
Current code SHA256 base64 `+P7hm52h8z0HHyobnTu8djctvEmfyCBtH5Irq9/0mzo=`.
Release evidence in `docs/evidence/weekly-small4-publication-release-20261228.json`.

## Public checkout and private deployment inputs

Keep the live overlay and the complete operation records outside source control.
The public JSON evidence is redacted. In particular, version identifiers used
for replay and rollback come from the private records. The release hash
identifies the actual deployed package. A source checkout is not that ZIP.

Start from `infra/terraform/lakehouse/weekly-small4.production.tfvars.example.json`
and supply the existing resource references in the ignored local overlay.
Never supply secret values. The published source uses Lambda's trusted
`DATA_BUCKET` setting in the form `energy-market-lake-<12 digit account>-<YYYYMMDD>`.
The account must match the regional secret ARN. Terraform checks the caller
account and scopes the secret policy to one resource. Offline tests use a
synthetic account. Rebuild and verify any future release independently.

## Scope and sequence

This maintains the existing Energy Lakehouse AI baseline and retirement migration.
The owner's chosen cadence is weekly refresh followed by insight, within GBP5/month.
The existing orchestration Lambda/state machine are reused; no always-on compute
or separate daily ingestion schedule is enabled. Monday07:30UTC processes the
prior complete GB settlement day. UTC scheduling remains UTC through UK DST.

`RefreshWeeklyEnergyInput → InitializeRun → ExportEnergyInput → IngestNewsSummary
→ CreateAiInputBundle → MergeAiInsightManaged → PublishDashboardSnapshot`.

Refresh invokes existing Elexon ingest, requires both GB raw objects, starts the
existing two-G.1X Glue job with a5-minute per-run timeout and no retries, verifies
Parquet/catalog location, then runs a date-filtered aggregate query. It waits
at most330seconds for ETL and60seconds for Athena, requesting cancellation at
the boundary. Lambda timeout600seconds; refresh Step Functions task540seconds.
The managed-model task has no automatic Step Functions retry for ambiguous
Lambda service outcomes. Other legacy states retain their existing retries.

## Data quality and provenance

- Authoritative AI input is private `dashboard/weekly-ai-input.json` in the lake.
  The old full dashboard JSON is not the source for this weekly route.
- Demand coverage can be incomplete: observed21December data had27/48 curated
  demand periods. Existing ETL left-joins prices to demand, losing price-only
  periods. Do not use that partial join to claim a complete daily mean price.
- When demand coverage is incomplete, validate all raw system-price periods
  against the GB day's expected46/48/50 periods. Reject duplicate/missing prices,
  wrong dates and nonfinite values. Compute the daily mean from complete raw
  prices only, set demand unavailable and cite the exact raw price object.
- When curated demand and prices are complete, report **daily peak demand** and
  **daily mean buy price**, with explicit dataset labels and aggregation guards.
- Weekly refresh additionally fetches Elexon ITSDO and validates every expected
  46/48/50 settlement period, dataset, date, timestamp and finite demand value.
  Complete ITSDO supplies **daily peak initial transmission system demand**;
  this is a different measure from ATL actual total load and INDO national demand.
  ATL history remains unchanged. On 21 December ITSDO supplied48/48 periods and
  peak42,895MW, while curated ATL remained27/48 (raw ATL28/48).
- Raw ITSDO is saved privately; an immutable combined validation report cites
  separate demand and price raw objects. The canonical energy reference points
  to that report. Invalid or unavailable ITSDO keeps demand unavailable with
  explicit coverage; there is no silent ATL/INDO substitution or interpolation.
- The source day and coverage limitation travel into bundle instructions and the
  public snapshot's freshness/quality checks. Do not invent demand, interpolate
  missing periods, or describe daily aggregates as instantaneous prices.
- Runtime considers fresh articles newest first, skips entire articles that do
  not fit, and selects up to six complete articles within the full
 12000-byte request screen; selection can be fewer. It does not truncate text.
  Source date must be today/yesterday, energy timestamps within36hours and news
  within168hours at run time. Old snapshots may remain visible between weekly
  runs, clearly dated; they must not be presented as daily fresh data.

## Provider, credentials and spend

Pinned model `mistral-small-2603`, endpoint `api.eu.mistral.ai`, explicit none
reasoning,4096 completion-token limit,temperature0.2. TLS verification enabled;
no redirects, retries or provider fallback. A60-second subprocess boundary wraps
model execution. Schema, reference membership, narrow price-unit checks, source
time bounds and aggregate labels are validated before private output writes.
This is not a general factuality or prompt-injection proof.

Secret `energy-market/mistral-small4-eu` is stored in London Secrets Manager,
with an exact-ARN read policy and AWS-managed encryption. Key remains in memory;
no value is placed in Git, Terraform state, command arguments or logs. Existing
Bedrock permission is temporarily retained for rollback and needs later review.

Owner accepted real-data EU processing and additional canary budget in the
current completion instruction. Training-disabled status remains owner-attested;
independent current console verification was unavailable. EU/EFTA inference is
not a full sovereign control-plane guarantee. See provider regional documentation.

The revised evaluation reservation ceiling isUSD0.55, separate from recurring
GBP5/month including fees. Retain prior failed/unknown reservations. A failed
full-chain run before model dispatch also keeps its conservative reservation;
never reset the journal to make room. Recurring five-run-month planning envelope
is aboutGBP1.63 under stated conservative tax/FX/other-service allowances; it
is not an enforced invoice cap. No free-tier benefits are assumed.

## Verification and recovery

Before enabling the schedule, require a successful private current-data canary,
a successful full chain, source-value/reference/coverage review and a valid
public snapshot. Inspect the Lambda/backend/model, exact secret ARN, state-machine
StartAt, private input key, Monday schedule and previous disabled ingestion rule.
Do not silently start extra workflows on failures or enlarge time/token bounds.

Private versioned recovery archive:
`s3://energy-market-lake-[workload-account]-20260405/operations/model-migration/20261222-small4/`.
It contains original ZIP/configuration/state-machine/schedule/role policies and
candidate definition/ZIP, with AES256 server-side encryption and public access
blocked. Preserve original versions and final candidate version identifiers.

On a regression, disable the weekly trigger and stop publication first. Restore
the baseline ZIP, full environment/timeout and original state-machine definition
from the archive. Restore the previous public snapshot if required. Remove only
new secret-read/weekly policies after restoring backend. Do not delete the key,
rotate credentials, reset data, or re-enable the old daily trigger implicitly.
Baseline model retirement is still a deadline, so rollback is temporary recovery.

Local files remain uncommitted unless the owner separately authorizes commit/push.
A future Terraform apply must include the reviewed weekly variable overlay;
broad apply of the existing dirty checkout can include unrelated changes.

## Terraform continuity

Use `infra/terraform/lakehouse/weekly-small4.production.tfvars.json` to preserve
the deployed flags,secret ARN reference and timeout. The reviewed ZIP is copied
under the ignored `.terraform/build/mistral_small4_weekly.zip`; restore it from
the versioned private candidate archive if absent. Never put the secret value
in this variable file. No broad Terraform apply was run during cutover; inspect
the full plan carefully because the checkout contains unrelated changes.

The first full-chain attempt failed before any model call because
`s3:GetBucketLocation` was missing. That single-bucket permission was added and
the full chain rerun SUCCEEDED. An earlier private semantic failure was corrected
with daily-mean prompt/validation guards before public publication. All reserved
amounts remain counted:USD0.51464112 of the approvedUSD0.55 evaluation ceiling.
Known three-call model usage during this completion step wasUSD0.00223971 before
tax/FX. No further paid retest is scheduled. Observe the first Monday execution
and actual spend before reviewing removal of the old Bedrock rollback permission.


## Demand repair recovery (22 December 2026)

The previous known-good price-only Small4 ZIP has hash
`Sj81hIMaoB/kRTeqcahcS2He6BO5NeUvrjJxFcoUPfQ=`. Restoring that ZIP recovers
price-only publication without changing the current secret, environment, IAM or
weekly schedule. The older Bedrock archive is historical recovery, not the
preferred rollback for this demand repair. Demand-repair artifacts are privately
versioned under `operations/model-migration/20261222-demand-fix/`.
The additional weekly public ITSDO request and small S3 objects add no always-on
resource; the GBP5/month operating ceiling and existing cost review remain.

Demand repair full chain `demand-itsdo-coverage-fix-20261222` SUCCEEDED and
CloudFront current snapshot/schema/value checks passed after one-file cache
invalidation. Evidence: `docs/evidence/demand-itsdo-coverage-fix-20261222.json`.
Current retained evaluation reservations areUSD0.52400784 ofUSD0.55; this supersedes
the earlier migration-only total above. Two demand-fix calls estimated combined
usageUSD0.001772925 before tax/FX; reservations are not invoice charges.


## Half-hourly GB Power view (22 December 2026)

Current Lambda hash `0YhjKzNXVtkHbaDrjsyZRku9ylei5tXBuw3J10bJimA=` supersedes
prior demand-only ZIP. Publisher additionally emits `power_profile_v1.json` and
`snapshots/run_id=<run>/power_profile_v1.json` from existing raw system prices and
ITSDO. Source date, commodity,46/48/50period count and exact UTC timestamps are
validated. Missing/invalid ITSDO yields null demand, never interpolation. A revised
price mean or demand peak differing from canonical input blocks publication.

UI leads with electricity imbalance buy/sell price lines (GBP/MWh), ITSDO bars
(MW), London interval labels, low/high/peak times and interval slider/readout.
This is demand, not executed electricity trading volume; it is not day-ahead
pricing. Coincident buy/sell curves are labelled. Gas context remains separate.
Weekly cadence means this is a dated source day, not live streaming or daily
scheduled ingestion. No extra Glue/model calls or new IAM/resources are required.

Profile tests: `.venv/bin/python scripts/check_power_profile.py`.
UI check: from `dashboard-ui`, `node scripts/check-power-day-chart.mjs` (offline
synthetic fixture), or pass a private validated profile path for actual-data check.
Build with `npm run build`. Browser verification remains separate from server
rendering. Observe both public profile/source-date consistency and snapshot at
next scheduled run. Recovery archive `operations/model-migration/20261222-power-day/`
contains previousgnt+ZIP and index version; previous assets remain for rollback.


## Seven-day daily-mean Power trends (22 December 2026)

Current Lambda SLDZPVfXDAiJs9jTdVwNG84JX/2U9WqkwsfiYlFMzhs= supersedes earlier
intraday ZIP. Publisher adds power_trends_v1.json and immutable run copy.14days
of complete half-hourly data produce daily mean system buy price(GBP/MWh) and
ITSDO demand(MW). Each trailing7day average includes that day and prior6complete
calendar days, equal daily weights. Initial6points and any window with a missing
metric staynull. Price and demand windows are independently validated. Demand
means are not the daily peak. Frontend checks exact recomputation and source date.

History uses one bounded ITSDO14day request and existing versioned raw price
objects. Missing price days may be fetched and validated through existing Elexon
per-day endpoint.8second HTTP timeout,2MiB limit and stop starting new pricefetches
at75seconds bound external requests; S3SDK retries/timeouts are separate,not a
hard global deadline. Source shortages leave gaps instead of blocking the known
intraday figures. Actual underlying AWS failures still require incident review.
Private power_history records full demand input and price versions for replay.
No model/Glue call,new infrastructure or daily schedule is added. Views refresh
weekly and retain source dates. For checks run scripts/check_power_trends.py;
from dashboard-ui run node scripts/check-power-trends.mjs (offline synthetic),
or pass a private actual trendsJSON path. Versioned rollback archive:
operations/model-migration/20261222-power-ma7/. First scheduled observation must
check seven-day arithmetic,complete source days and date alignment at preferred
https://energy.mixidility.com/. Evidence power-seven-day-moving-averages-20261222.json.

## 28 December publication repair • deployed and accepted

The checklist below records the completed release. Do not repeat it.
Both hosts passed live checks. The redacted acceptance record
is in `docs/evidence/weekly-small4-publication-release-20261228.json`.
The original observation and local repair evidence remain pre-release records.
The next naturally qualifying refresh must confirm private price pinning.
The spend gate is independent and remains pending.

### Decision and scope

Use the archived run's half-hourly profile for both electricity citations.
Average `buy_price_gbp_mwh` and take the maximum of `demand_mw` over all
settlement periods. The trend series contains **mean** demand. The rolling
profile can change next Monday. Neither is a stable citation for the peak.
Keep the original run's profile, trends, provenance, insight and snapshot
untouched. The public run identifier is restricted to the existing public
profile path. Private lake identifiers and versions stay out of the snapshot.

Pin the raw price version returned by the same Amazon Simple Storage Service
(S3) read that supplies the mean. A later lookup could identify a revision.
The new private report stores this alongside the demand version. This applies
when the raw fallback is used. A complete Athena partition is a different
source and has no single raw object version. The old report remains path-only.
Its price version was corroborated separately by the archived history.
No extra version read, permission, model input or report backfill is needed.

### Local rehearsal

Use a private, owner-only directory outside the checkout. Keep the saved inputs
unchanged. The replay requires the original private observation JSON and capture layout, including
`execution.json`, four private contract files, provenance, raw-price and
raw-demand with metadata, power-history, history-price-YYYY-MM-DD and the
three public *-immutable copies. If the capture is gone, recover the recorded
versions read-only and compare their hashes before use. Never substitute a new
run. Set PRIVATE_OBSERVATION to the unredacted observation file, OBS to
the private input directory and OUT to a fresh private
directory. Run from the repository root with absolute paths.

```sh
set -e
.venv/bin/python scripts/check_weekly_publication.py
.venv/bin/python scripts/check_weekly_publication.py --replay "$OBS" \
  "$PRIVATE_OBSERVATION" > "$OUT/snapshot.json"
day=$(.venv/bin/python -c 'import json,sys; print(json.load(open(sys.argv[1]))["metadata"]["latest_date"])' "$OUT/snapshot.json")
(
  cd dashboard-ui
  node scripts/check-weekly-publication.mjs "$OUT/snapshot.json"
  node scripts/check-power-day-chart.mjs "$OBS/power_profile_v1-immutable.json" "$day"
  node scripts/check-power-trends.mjs "$OBS/power_trends_v1-immutable.json" "$day"
)
```

The replay regenerates snapshot time only. Verify the insight, news, price,
peak and counts before any promotion. Stored usage belongs to the one scheduled
call. Do **not** invoke the normal publish action to recover this snapshot.
It would also fetch history and rewrite run copies. Use the validated local
JSON alone for the data repair.

### Authorised release procedure used on 28 December

1. Reconfirm account [workload-account], eu-west-2, no active run and no newer
   publication. Compare the function hash, revision, S3 versions, entity tags,
   public hashes and archived profile with the repair evidence. Stop on drift.
   Keep a versioned private copy of the current ZIP and prior public objects.
   Verify restore access and check the previous JavaScript asset still resolves.
2. For future weeks, base the package on the verified
   `.terraform/build/mistral_small4_weekly.zip` under `infra/terraform/lakehouse`.
   Preserve archive entries and metadata. Replace only `energy_market/news_ai.py`,
   `energy_market/weekly_refresh.py` and the `publish_dashboard_snapshot`
   function in the packaged `news_ai_orchestration.py`. The working handler has
   other code outside this scope. Compare member contents, check the candidate
   hash and rerun `scripts/check_mistral_small_candidate_package.py` and
   `scripts/validate_mistral_small_linux.py` with the candidate ZIP. Update
   **code only** on `energy-market-news-ai-orchestration` with the expected
   revision, wait for success and compare the returned hash. Align the
   ignored Terraform package only after acceptance. No Terraform apply.
3. Build the UI without copying the public directory. In
   `energy-market-dashboard-public-[workload-account]-20260511` upload only the new
   hashed JavaScript asset, verify the existing stylesheet hash, then promote
   the new index with its original cache policy. Keep the old assets. Never
   sync the directory or upload historical dashboard data. Store the validated
   candidate at a **new**, write-once repair key under `snapshots/repairs/`,
   then conditionally replace only `dashboard_snapshot_v1.json`. Use S3
   conditional writes against captured entity tags for mutable keys and
   require an absent key for the repair copy. Set JSON content type and
   revalidation caching. Record all resulting version IDs and hashes.
4. Invalidate only `/`, `/index.html` and `/dashboard_snapshot_v1.json` on
   CloudFront distribution `E2H9BGRGYAHKPN`. Wait for completion. No changes
   to the schedule, workflow, ingestion, permissions, model or secrets.
   No inference, Glue, Athena or manual workflow execution. No P3 transition.

### Acceptance and rollback

- On both energy.mixidility.com and d28yo76if4k3l1.cloudfront.net require HTTP
  200 and matching deployed bytes for the index, JavaScript and new snapshot.
  Validate the public schema and inspect the live browser. Follow both anchors
  to the original run's JSON, reject HTML fallbacks and verify its hash. Check
  27 December, 48/48 periods, £26.49/MWh mean buy and 35,303 MW peak initial
  transmission system demand (ITSDO). The partial actual total load (ATL)
  dataset stays separate. Verify unchanged trend and profile hashes.
- Require 18 curated, 12 displayed and 1 selected for model input. Curated
  publication dates span 22–28 December. The cited article is dated 28 December.
  Retain individual article dates, the uncalibrated confidence warning and the
  historical portfolio label. Reject local-demo text, private references,
  credentials, wrong units, wrong dates or changed insight content.
- Check the existing weekly rule and disabled daily rule are unchanged. Future
  private version pinning can only be confirmed on a later natural raw-price
  run. Do not run a canary. Do not claim actual monthly spend from this repair.
- On failure stop promotion. Check for concurrent changes first. Restore only
  affected keys from the prechange snapshot and index versions as new current
  versions. Keep older assets available, repeat the same invalidation and
  verify prior hashes. Restore the previous Lambda ZIP using a fresh revision
  guard if code changed. Preserve evidence and notify the owner. Returning to
  the old snapshot also restores the known labelling defects, so the gate
  stays blocked. Escalate any unsafe disclosure for separately authorised
  containment. Never delete history or alter schedule or permissions here.

### Cost boundary

No new recurring resource or inference. Allow fewer than 100 small S3 requests,
under 5 MiB of incremental retained artifacts for this release and a bounded
two-host verification. Budget USD 0.01 as a planning allowance for these
requests, storage and transfer, excluding user traffic and taxes. On pay-as-you-go
CloudFront the first 1,000 invalidation paths per account per month are free,
then USD 0.005/path. Three paths cost up to USD 0.015 and rollback adds up to
USD 0.015. Combined planning allowance USD 0.04 including one rollback, before
tax and currency conversion. Check plan and usage before release. This is
separate from the open GBP 5/month reconciliation and historical reservations.
See [CloudFront pricing](https://aws.amazon.com/cloudfront/pricing/pay-as-you-go/)
and [account-wide path counting](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/PayingForInvalidation.html).
