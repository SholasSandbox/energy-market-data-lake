# Energy Market Data Lake + News Insight Dashboard

<!-- markdownlint-disable MD013 -->

A budget-conscious AWS portfolio project for ingesting energy market data,
transforming it into a queryable lakehouse, and presenting decision-ready
dashboard outputs. The implemented baseline is a serverless energy data lake
using Lambda, S3, Glue, Athena, EventBridge, and an operator-focused React
dashboard. The news + AI extension adds RSS summaries, strict JSON contracts,
a deterministic AI-style merge, failure samples, a public-safe dashboard
snapshot, and a live-proven AWS Step Functions orchestration path.

Region: **eu-west-2 (London)**

## Weekly electricity and news

[Production dashboard](https://energy.mixidility.com/) · [Operations](docs/runbooks/weekly-small4-operations.md) · [Release checks](docs/evidence/weekly-small4-publication-release-20261228.json)

The 28 December 2026 scheduled run verified the Monday 07:30 UTC workflow.
It processes the previous complete Great Britain settlement day, refreshes the
news selection and invokes Mistral Small 4 in the EU. Each electricity citation
links to that run’s half-hourly prices and initial transmission system demand
(ITSDO). The dashboard distinguishes daily peak demand from the trend chart’s
daily mean. News articles retain their own publication dates.

The technical migration is complete. [Expenditure reconciliation](docs/evidence/weekly-small4-spend-review-20261228.json)
remains open pending billing data. Bedrock permissions remain available for
rollback. The static GitHub Pages build does not include the weekly AWS feeds.

## Programme Governance

`docs/planning/sap-c02-readiness-tracker.md` controls near-term scope,
sequencing, and completion criteria. The implemented platform described here
is the Energy Data Lakehouse case study for SAP-C02 preparation. `PLANS.md`
preserves delivery history and the current execution sequence, but it does not
override tracker deferrals.

## Project Scope

### Implemented Today

- Scheduled ingestion path using EventBridge and Lambda.
- Raw S3 landing zone for energy market payloads.
- Glue crawler and Glue ETL pattern for raw-to-curated transformation.
- Athena query layer over curated Parquet data.
- Evidence generation under `docs/evidence/`.
- HTML dashboard generation from Athena-backed data.
- React + TypeScript dashboard under `dashboard-ui/`, with a Phase 10
  `Overview` page for alerts, executive KPIs, P&L drivers, risk coverage,
  market context, AI insight, and data-quality state.
- ENTSOG gas proof from raw ingestion through curated Parquet, Glue Catalog, Athena query, and validation evidence.
- ENTSOG gas context cards and selected pointDirection table in the React dashboard.
- Local RSS/news ingestion evidence.
- Expanded public-safe market-news article grid for gas and electricity context.
- JSON schema contracts for energy, news, AI insight, and dashboard snapshot outputs.
- Local AI input bundle and deterministic AI insight merge.
- Validator checks for good evidence and intentionally bad failure samples.
- Public-safe dashboard snapshot loaded by the React app.
- Visible data freshness warning for old local demo evidence.
- Phase 8 AWS AI insight orchestration with Lambda, Step Functions, S3
  artifacts, validation gates, failed-run quarantine, and manual execution
  evidence.
- Phase 10 responsive dashboard evidence for desktop, tablet, and mobile.
- Phase 11 deterministic dashboard filters with URL-backed state, filtered
  portfolio views, export metadata, and desktop/mobile evidence.
- Phase 12 Terraform foundation for private S3 plus CloudFront dashboard
  delivery, disabled by default until a live hosting decision.
- Phase 13 dashboard hosting publish/runbook proof with plan-only evidence and
  explicit `--apply` for live S3/CloudFront writes.
- Phase 14D ingestion Lambda reconciliation applied with rollback evidence,
  smoke invoke proof, Terraform tags, and a clean post-apply Terraform plan.
- Phase 14E dashboard hosting apply-candidate plan reviewed cleanly:
  CloudFront/OAC/response headers/S3 bucket policy only.
- Phase 14F CloudFront hosting live apply completed with dashboard publish,
  invalidation, HTTP header evidence, and clean post-apply Terraform plan.
- Phase 15 hosted-dashboard demo hardening adds the live CloudFront URL and
  verification path to the demo walkthrough.
- Phase 16 restored the live AI `dashboard_snapshot_v1.json` path from the
  successful Phase 8 curated artifacts without changing infrastructure.
- Phase 17 managed AI refresh preflight selects a Bedrock-first path while
  keeping deterministic fallback, schedules disabled, and Terraform apply out
  of scope.
- Phase 17A adds a code-only Bedrock adapter and `MergeAiInsightManaged`
  handler path with fake-client validation and no live model invocation.
- Phase 17B confirms the first live Bedrock invocation should not run yet:
  Claude 3 Haiku needs model-agreement access, while Mistral Ministral 8B needs
  provider-specific adapter proof first.
- Phase 17C adds Mistral request/response compatibility behind fake-client
  proof, keeping Anthropic support and deterministic fallback intact.
- Phase 17D performs one live Mistral invocation under the `$0.10` cap; output
  is rejected by `ai_insight_v1`, proving the validation gate protected the
  dashboard.
- Phase 17E hardens the Mistral prompt and response-shape handling locally,
  accepting only the observed one-key `ai_insight` wrapper before schema
  validation and proving the behavior with fake-client tests.
- Phase 17F performs one controlled second live Mistral invocation; the output
  is stopped before validation because it is incomplete fenced JSON, proving no
  live retry or dashboard publish should happen without another local hardening
  slice.
- Phase 17G hardens the Mistral JSON-completion path locally, raises the
  managed output-token default to `1600`, and adds fake-client coverage for
  incomplete fenced JSON before any third live call.
- Phase 17H performs one controlled third live Mistral invocation; the raised
  token cap prevents truncation, but validation still rejects a root
  `ai_insight_v1` wrapper before any dashboard publish.
- Phase 17I hardens root-wrapper handling locally, accepting only the exact
  `ai_insight_v1` wrapper while keeping broad wrapper shapes rejected.
- Phase 17J preflight recommends a fourth controlled live Mistral invocation
  as a go candidate, but does not invoke Bedrock without explicit approval.
- Phase 17J execution performs one controlled fourth live Mistral invocation;
  root-wrapper normalization works live, but schema validation still rejects
  missing nested insight fields before any dashboard publish.
- Phase 17K hardens the nested Mistral insight-field contract locally after the
  Phase 17J validation failure, requiring exact insight fields, separate
  energy/news reference arrays, and `validation_notes` as an array before any
  fifth live call.
- Phase 17L preflight recommends a fifth controlled live Mistral invocation as
  a go-candidate, but does not invoke Bedrock without explicit approval.
- Phase 17L execution performs one controlled fifth live Mistral invocation;
  output advances beyond the Phase 17J missing-field failure but still fails
  validation on nested object shape before any dashboard publish.
- Phase 17M hardens nested Mistral object shapes locally, requiring
  `time_window` as a `{start,end}` object and forbidding extra reference fields
  such as `value` before any sixth live call.
- Phase 17N preflight recommends a sixth controlled live Mistral invocation as
  a go-candidate, but does not invoke Bedrock without explicit approval.
- Phase 17N execution performs one controlled sixth live Mistral invocation;
  output passes `ai_insight_v1` validation in memory, but no payload is
  committed or published because the boundary was sanitized metadata only.
- Phase 17O preflight holds dashboard publish and managed workflow deployment
  as no-go decisions until a public-safe validated payload is captured as a
  separate evidence boundary.
- Phase 17P captures a public-safe, schema-valid managed AI payload as evidence
  while keeping dashboard publish and managed workflow deployment blocked.
- Phase 17Q converts the Phase 17P payload into a local
  `dashboard_snapshot_v1` candidate and keeps publish blocked until managed
  source links are hardened for the public dashboard.
- Phase 17R hardens dashboard source-link generation locally so managed energy
  references use public dashboard targets while external news URLs are
  preserved.
- Phase 17S makes the managed AI dashboard publish a go-candidate, but keeps
  S3 writes and CloudFront invalidation blocked until explicit execution
  approval.
- Phase 17S execution publishes the approved managed AI dashboard snapshot to
  CloudFront latest plus immutable snapshot paths, with rollback evidence.
- Phase 17T verifies the hosted dashboard demo after managed AI publication:
  CloudFront routes, latest snapshot, immutable snapshot, schema validation,
  and source-link hardening all pass read-only checks.
- Phase 17U keeps managed workflow deployment blocked after preflight review.
- Phase 17V models the managed workflow Terraform/IAM delta plan-only.
- Phase 17W execution applies managed workflow routing while schedules remain
  disabled.
- Phase 17X records managed workflow smoke execution as a publish-capable
  go-candidate only.
- Phase 17Y runs one manual managed workflow smoke; it fails safely before
  Bedrock because the deployed Lambda package is stale.
- Phase 17Z proves the Lambda package refresh preflight locally: the rebuilt
  package contains `MergeAiInsightManaged`, while apply remains blocked until
  explicit approval.
- Phase 17Z execution refreshes the deployed Lambda package with the normal
  root Terraform plan; the live code hash now matches the package containing
  `MergeAiInsightManaged`, while no workflow retry or dashboard publish occurs.
- Phase 17AA records the managed workflow second smoke as a go-candidate, not
  automatic execution, after confirming Lambda refresh, rollback metadata,
  schedule-disabled state, and Terraform no-change.
- Phase 17AA execution runs one controlled managed workflow smoke successfully:
  the managed Bedrock/Mistral merge validates, publishes latest plus immutable
  dashboard snapshots, and leaves schedules disabled.
- Phase 17AB verifies the hosted dashboard after the successful managed
  workflow smoke; latest and immutable snapshot paths are healthy, but managed
  workflow source labels need sanitization before the demo surface is fully
  hardened.
- Phase 17AC locally hardens managed workflow source-label generation so
  private lake references collapse to public-safe dashboard evidence labels;
  deployment/publish remains a separate decision boundary.
- Phase 17AD keeps source-label publish/deployment decision-only: the deployed
  Lambda package does not yet contain the sanitizer, and the current root plan
  is unsafe because it includes unrelated CloudFront and Bedrock IAM removal.
- Phase 17AE rebuilds the local Lambda package with the source-label sanitizer
  and captures a safe no-destroy root plan; package refresh remains explicit
  approval only.
- Phase 17AE execution refreshes the deployed Lambda package with the
  source-label sanitizer; schedules remain disabled, no workflow smoke runs,
  and the dashboard snapshot stays unchanged.
- Phase 17AF records the post-refresh smoke as a go-candidate only: the live
  Lambda hash matches the sanitizer package, Terraform is no-change, schedules
  remain disabled, and any workflow run still requires explicit approval.
- Phase 17AG runs one controlled post-refresh managed workflow smoke
  successfully: generated artifacts validate, source labels are public-safe,
  schedules remain disabled, and the immutable Phase 17AG snapshot is healthy;
  the normal CloudFront latest path still needs cache verification.
- Phase 17AH verifies dashboard cache state read-only: S3 latest and the
  immutable Phase 17AG CloudFront path are healthy, while the normal
  CloudFront latest path still serves the cached Phase 17AA snapshot.
- Phase 17AI decides that the next cache-resolution step should be a
  single-path CloudFront invalidation candidate for `/dashboard_snapshot_v1.json`
  only, but does not execute it automatically.
- Phase 17AJ executes that approved single-path invalidation, waits for
  completion, and verifies normal CloudFront latest now serves the Phase 17AG
  dashboard snapshot while schedules remain disabled.
- Phase 17AK verifies the hosted demo read-only after cache resolution:
  dashboard routes return `200`, latest and immutable Phase 17AG snapshots
  match, source labels are public-safe, and schedules remain disabled.
- Phase 17AL keeps the managed workflow as a manual-only proven path for now:
  immediate schedule enablement is no-go until a separate operating preflight
  reviews cost, alerting, rollback, freshness, and stop criteria.
- Phase 17AM keeps schedule enablement no-go after the dedicated preflight:
  the candidate Terraform plan is narrow, but the failure SNS topic has no
  subscriptions, so recurring automation still lacks an evidenced alert path.
- Phase 17AN turns the accepted alerting recommendation into a no-apply
  preflight: the existing failure topic remains unsubscribed, the accepted
  email subscription plan is one add, stop-control commands are documented,
  and schedule enablement remains blocked.
- Phase 17AN execution applies the SNS email subscription only: Terraform adds
  one resource, but the operator receives unsubscribe confirmations rather than
  the test alert and SNS list/topic counters show no active subscription, so
  schedule enablement stays blocked pending corrective subscription preflight.
- Phase 17AO completes that correction preflight: normal Terraform planning
  does not repair the inactive SNS subscription, while a controlled replacement
  plan is narrow, so schedule enablement remains blocked until an approved
  subscription replacement and mailbox test succeed.
- Phase 17AO execution applies that replacement successfully, confirms the SNS
  endpoint, sends one test publish, and verifies mailbox receipt; schedule
  enablement remains blocked until a separate schedule decision explicitly
  approves automation.
- Phase 17AP rechecks that schedule decision boundary: alerting remains
  confirmed, the current Terraform plan is clean, and the enablement candidate
  is one EventBridge rule state change, so schedule enablement is a
  go-candidate only after explicit approval.
- Phase 17AQ applies that explicit approval: normal root Terraform enables
  only the managed workflow EventBridge schedule, SNS remains confirmed, the
  dashboard snapshot remains unchanged, and the next expected daily run is
  `2026-06-08T07:30:00Z`.
- Phase 17AR observes the enabled schedule read-only: the June 8, 9, and 10
  scheduled EventBridge runs all succeed, the dashboard snapshot updates from
  scheduled publication, SNS remains confirmed, and Terraform remains clean.
- Phase 17AS adds an opt-in Terraform-managed AWS Budgets candidate for the
  managed workflow service basket; default Terraform remains no-change, and
  the budget apply remains a separate explicit execution decision.
- Phase 17AT applies that budget guardrail only: Terraform creates the
  service-filtered `$1` monthly AWS Budget, notifications verify as `OK`, the
  accepted email is subscribed, and postapply Terraform is no-change.
- Phase 17AU observes scheduled operation with the budget guardrail in place:
  the June 11 and June 12 scheduled runs succeed, S3 latest plus immutable
  dashboard snapshots publish, failed-artifact evidence stays empty, budget
  notifications remain `OK`, and Terraform remains no-change.

### Managed AI Current State And Remaining Extensions

- Amazon Bedrock `InvokeModel` was the previous managed inference boundary. Scheduled Step Functions runs, schema and
  sanitization gates, failed-path handling, SNS notification, public-safe
  publication, and the AWS Budget guardrail have evidence through Phase 17AU.
- The managed Lambda now bounds the Bedrock client to a 5-second connect
  timeout, 60-second read timeout, and one total attempt. The 2026-09-01
  targeted update and controlled smoke are recorded in
  `docs/evidence/ai-orchestration-managed-timeout-fix-20260901.md`.
- Step Functions plus Lambda remains the current workflow-orchestration
  boundary. A direct Step Functions-to-Bedrock integration is an optional
  later optimization, not a current gap.
- OpenClaw on ECS/Fargate has been rejected and removed from the target because
  the current use case does not justify a self-hosted general agent runtime.
- LangGraph remains deferred until a measured need exists for cyclic,
  stateful, resumable, streaming, or human-in-the-loop agent execution.
- Multi-agent orchestration and fine-tuning remain deferred. Raw model text
  publication remains rejected rather than deferred.
- The proposed read-only evidence-grounded analyst path remains design-only
  under ADR 0006. Its P1 evaluation contract is complete at
  `docs/planning/ai-orchestration-p1-evaluation-contract-20260901.md`; P2 WP1
  selected the bounded 8-plus-8 evidence set, WP2 defines its authority,
  classification, access, citation and revocation rules, and WP3 defines
  question-relative freshness, immutable version, manifest-fallback and
  material-conflict rules. WP4 now defines the strict versioned structured-
  evidence schema, closed query parameters, value-state semantics, provenance/
  citation split and reason-checked examples. WP5 now defines the strict
  versioned document-evidence schema, bounded passage and metadata-only modes,
  lifecycle gate, provenance/citation split and reason-checked examples. WP6
  now defines the strict immutable local corpus manifest, exclusion register,
  deterministic hashes, lifecycle/fallback boundary and visibly partial
  evaluation coverage. WP7 now instantiates the exact 28-case set with the
  7/7/14 split, separate holdout gold, isolated adversarial fixtures and pinned
  scoring assertions. WP8 now provides durable schema and semantic validation,
  including nine reason-checked negative mutations, and records the P2 decision
  to advance. A bounded P3 local retrieval benchmark may begin only after
  explicit continuation and still precedes model, managed-service or AWS
  topology selection.
- DNS, ACM certificate, and a custom domain remain optional dashboard
  extensions.

See
`docs/adr/0007-bedrock-runtime-and-orchestration-framework-boundary.md` for the
runtime decision, alternatives, and reconsideration triggers.

## Current Data Scope

- **UK electricity (Elexon)**: demand by bidding zone (GSP proxy) and system prices (SBP/SSP).
- **EU electricity (ENTSO-E)**: actual load and day-ahead prices for GB, FR, DE-LU, and NL.
- **EU gas (ENTSOG)**: raw and curated physical flows plus allocation-based demand proxy using selected pointDirection IDs.
- **News summaries**: local RSS evidence linked to energy market movements.

## Current Architecture

```text
External Energy APIs
  |-- Elexon
  |-- ENTSO-E
  `-- ENTSOG
        |
        v
Energy ingestion EventBridge schedules
created but disabled
        |
        v
Lambda Ingestion
        |
        v
S3 Raw Zone
        |
        v
Glue Crawler + Glue ETL
        |
        v
S3 Curated Zone
        |
        v
Athena
        |
        v
Approved dashboard JSON / React Dashboard
```

## News + AI Orchestration Architecture

```text
Energy dashboard input + RSS Feeds
        |
        v
Private AWS Processing Boundary
  Weekly EventBridge schedule (verified 2026-12-28)
  cron(30 7 ? * MON *) -> Step Functions
        |
        v
  GB refresh + Lambda orchestration + EU Mistral Small 4
        |
        v
  validate + write run-scoped S3 artifacts
        |
        v
  validate ai_insight_v1 and dashboard_snapshot_v1
        |
        +------------------+
        |                  |
      valid             invalid
        |                  |
        v                  v
 dashboard bucket     S3 failed/ + SNS + CloudWatch
```

The public dashboard must never read directly from raw, curated, audit, or failed lake data.

The December weekly schedule supersedes the earlier daily schedule. [September 1, 2026 evidence](docs/evidence/ai-orchestration-managed-timeout-fix-20260901.md)
verified the AI EventBridge schedule enabled at `cron(30 7 * * ? *)` (daily at
07:30 UTC) and successful scheduled executions, including that day's run.
This dated verification does not independently confirm today's live AWS state.
The separate energy ingestion schedules are documented above as created but
disabled; the AI schedule evidence does not establish their status. Earlier
Phase 8 and Phase 17 manual execution and schedule-disabled descriptions below
remain historical rollout evidence.

## Local MVP Flow

```text
Local energy evidence + RSS feeds
        |
        v
validated energy_input_v1 + curated news_summary_v1
        |
        v
AI input bundle
        |
        v
deterministic local AI merge
        |
        v
validated ai_insight_v1
        |
        v
public dashboard_snapshot_v1.sample.json
        |
        v
React dashboard
```

## Demo Evidence

Use these artifacts to review or present the local MVP:

- Walkthrough: `docs/demo-walkthrough.md`
- Phase 10 Overview screenshots:
  - `docs/evidence/screenshots/dashboard-phase10-overview-desktop-20260514.png`
  - `docs/evidence/screenshots/dashboard-phase10-overview-tablet-20260514.png`
  - `docs/evidence/screenshots/dashboard-phase10-overview-mobile-20260514.png`
- Screenshot: `docs/evidence/screenshots/dashboard-week4-local-mvp.png`
- Tabbed dashboard screenshots:
  - `docs/evidence/screenshots/dashboard-energy-overview-tabs-20260507.png`
  - `docs/evidence/screenshots/dashboard-power-tab-20260507.png`
  - `docs/evidence/screenshots/dashboard-gas-tab-20260507.png`
  - `docs/evidence/screenshots/dashboard-gas-tab-7day-trends-20260507.png`
- Public dashboard snapshot: `dashboard-ui/public/dashboard_snapshot_v1.sample.json`
- Expanded news refresh evidence: `docs/evidence/news-refresh-expanded-20260507.md`
- Curated AI insight evidence: `docs/evidence/curated/ai_insight_v1.sample.json`
- ENTSOG gas Phase 5 evidence: `docs/evidence/run-entsog-gas-20260506.md`
- ENTSOG Athena validation: `docs/evidence/athena-gas-schema-20260506.md`
- ENTSOG Athena query summary: `docs/evidence/athena-gas-query-summary-20260506.md`
- ENTSOG dashboard gas evidence: `docs/evidence/phase7-dashboard-gas-20260507.md`
- ENTSOG 7-day gas trend evidence: `docs/evidence/gas-7day-trend-20260507.md`
- Phase 8 AWS live execution evidence: `docs/evidence/phase8-aws-live-execution-20260511.md`
- Phase 8 operational runbook: `docs/phase-8-operational-runbook.md`

Run the local evidence pipeline:

```bash
source .venv/bin/activate
python scripts/ingest_news_local.py
python scripts/export_energy_input_local.py
python scripts/create_ai_input_bundle_local.py
python scripts/merge_ai_insight_local.py
python scripts/publish_dashboard_snapshot_local.py
python scripts/validate_contracts.py --include-evidence --check-failures
```

Expected result:

```text
All contracts are valid.
```

## Repository Layout

```text
athena/                Athena queries and machine-readable query contracts
config/                Sample environment settings
dashboard-ui/          React + TypeScript dashboard application
diagrams/              Mermaid, SVG, PNG, and generated architecture diagrams
docs/                  Active documentation and implementation plans
docs/adr/              Accepted historical Architecture Decision Records
docs/adrs/             Current ADR template and issue-driven ADR drafts
docs/archive/          Historical completed plans and old demo artifacts
docs/exam-prep/        SAP-C02 practice logs and review artifacts
docs/evidence/         Generated run, schema, and dashboard evidence
docs/evidence/screenshots/
                       Dashboard screenshots for portfolio/demo use
glue/                  Glue ETL code
infra/terraform/       Terraform Infrastructure as Code for AWS lakehouse resources
lambda/                Lambda ingestion code
recovery/              Local-only recovery artifact inventory and claim boundary
scripts/               Local/demo helper scripts
```

## S3 Layout

Current and target storage layout:

```text
s3://<bucket>/
  raw/
    source=elexon/
      dataset=atl/
        date=YYYY-MM-DD/
      dataset=system_prices/
        date=YYYY-MM-DD/
    source=entsoe/
      dataset=actual_load/
        zone=gb|fr|de|nl/
        date=YYYY-MM-DD/
      dataset=day_ahead_prices/
        zone=gb|fr|de|nl/
        date=YYYY-MM-DD/
    source=entsog/
      dataset=gas_flow/
        point_direction=<id>/
        date=YYYY-MM-DD/
      dataset=gas_demand/
        point_direction=<id>/
        date=YYYY-MM-DD/
    source=news/
      dataset=rss_summary/
        date=YYYY-MM-DD/
  curated/
    dataset=electricity/
      source=elexon|entsoe/
      region=gb|fr|de|nl/
      date=YYYY-MM-DD/
    dataset=gas/
      region=eu/
      date=YYYY-MM-DD/
    dataset=news/
      date=YYYY-MM-DD/
  audit/
  failed/
  archive/
```

## Cost Controls

- Keep ingestion scheduled rather than always on.
- Use S3 lifecycle rules for raw data.
- Store curated data as partitioned Parquet to reduce Athena scan costs.
- Run Glue jobs daily, weekly, or manually for demo needs.
- Keep Lambda payloads and runtimes small.
- Avoid NAT Gateway, RDS, and always-on EC2 for the MVP.
- Add AWS Budget alerts before any live demo period.

## Local And Demo Commands

Set up the local Python helper environment:

```bash
cd /Users/[redacted-user]/Workspace/cloud-projects/energy-market-data-lake
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
```

Validate the JSON schema contracts:

```bash
python scripts/validate_contracts.py
```

Validate the read-only Athena query inventory and its failure-path tests:

```bash
python scripts/validate_athena_query_contracts.py
python -m unittest discover -s tests -p 'test_*.py' -v
```

Build a machine-readable local recovery-readiness report:

```bash
python scripts/check_lakehouse_recovery_preflight.py \
  --output /tmp/lakehouse-recovery-preflight.json
```

The preflight inventories and hashes the repository artifacts needed to
reconstruct and validate the core S3, Lambda, Glue, Athena, IAM, and contract
paths. A dirty working tree is reported as a warning because its hashes do not
represent an approved recovery baseline. This check does not contact AWS, set
an RTO/RPO, or prove restore, failover, failback, or business-data integrity.

Run the local news + energy + AI insight pipeline:

```bash
export AWS_REGION=eu-west-2
export S3_BUCKET=energy-market-lake-464975959576-20260405
python scripts/generate_dashboard.py \
  --region "${AWS_REGION}" \
  --bucket "${S3_BUCKET}" \
  --output-location "s3://${S3_BUCKET}/athena-results/" \
  --output-json dashboard-ui/public/dashboard-data.json
python scripts/ingest_news_local.py
python scripts/export_energy_input_local.py
python scripts/create_ai_input_bundle_local.py
python scripts/merge_ai_insight_local.py
python scripts/publish_dashboard_snapshot_local.py
python scripts/validate_contracts.py --include-evidence --check-failures
```

Expected result:

```text
All contracts are valid.
```

Run the full demo closeout flow:

```bash
cd /Users/[redacted-user]/Workspace/cloud-projects/energy-market-data-lake
BACKFILL_DAYS=30 ./scripts/closeout_demo.sh
```

Generate a polished HTML dashboard from Athena curated data:

```bash
cd /Users/[redacted-user]/Workspace/cloud-projects/energy-market-data-lake
python3 scripts/generate_dashboard.py
```

Generate JSON for the React app:

```bash
cd /Users/[redacted-user]/Workspace/cloud-projects/energy-market-data-lake
python3 scripts/generate_dashboard.py \
  --bucket energy-market-lake-464975959576-20260405 \
  --output-json dashboard-ui/public/dashboard-data.json
```

Run the React dashboard locally:

```bash
cd /Users/[redacted-user]/Workspace/cloud-projects/energy-market-data-lake/dashboard-ui
npm install
npm run dev -- --host 127.0.0.1
```

Verify the app and public snapshot are served:

```bash
curl -I http://127.0.0.1:5173/
curl -I http://127.0.0.1:5173/dashboard_snapshot_v1.sample.json
```

Run a manual Phase 8 AWS orchestration proof:

```bash
export AWS_REGION=eu-west-2
export AI_ORCHESTRATION_STATE_MACHINE_ARN="arn:aws:states:eu-west-2:464975959576:stateMachine:energy-market-ai-insight-orchestration"
export EXECUTION_NAME="phase8-manual-$(date -u +%Y%m%dT%H%M%SZ)"

aws stepfunctions start-execution \
  --state-machine-arn "${AI_ORCHESTRATION_STATE_MACHINE_ARN}" \
  --name "${EXECUTION_NAME}" \
  --input '{}' \
  --region "${AWS_REGION}" \
  --query executionArn \
  --output text
```

The full operational runbook, including preflight, artifact verification, and
failure drill commands, lives in `docs/phase-8-operational-runbook.md`.

Find ENTSOG pointDirection IDs:

```bash
python3 scripts/entsog_point_directions.py --countries GB,UK,FR,DE,NL
python3 scripts/entsog_point_directions.py --countries GB,UK,FR,DE,NL --ids-only
python3 scripts/entsog_point_directions.py --countries GB,UK,FR,DE,NL --ids-only --max-results 4
python3 scripts/entsog_point_directions.py --countries GB,UK,FR,DE,NL --save-env
```

Seed set validated on 2026-05-03 for both `Physical Flow` and `Allocation`:

```text
BE-TSO-0001ITP-00061entry,BE-TSO-0001ITP-00115exit,CZ-TSO-0001ITP-00537entry,BE-TSO-0001ITP-00555exit
```

ENTSOG uses `UK` in operator-point metadata; the helper treats requested `GB` as `GB,UK` for gas selection.

Live-check a seed set:

```bash
python3 scripts/check_entsog_seed.py \
  --point-directions "BE-TSO-0001ITP-00061entry,BE-TSO-0001ITP-00115exit,CZ-TSO-0001ITP-00537entry,BE-TSO-0001ITP-00555exit" \
  --date 2026-05-03
```

Validate the curated gas Athena table:

```bash
python3 scripts/validate_athena_schema.py \
  --region eu-west-2 \
  --database energy_market_lake \
  --table curated_dataset_gas \
  --output-location s3://energy-market-lake-464975959576-20260405/athena-results/ \
  --expected-sources entsog \
  --output-file docs/evidence/athena-gas-schema-$(date +%Y%m%d).md
```

## Active Documentation

- `docs/planning/sap-c02-readiness-tracker.md`: controlling scope, sequence,
  progress, and completion tracker.
- `PLANS.md`: active SAP-C02 execution sequence plus historical delivery record.
- `docs/exam-prep/wrong-answers.md`: durable SAP-C02 wrong-answer log seeded
  from the tracker.
- `docs/adrs/`: ADR template and issue-driven drafts; accepted ADRs remain
  under `docs/adr/`.
- `docs/setup.md`: setup guide for the serverless energy lakehouse path.
- `docs/phase-1-stabilize-ingestion-lakehouse.md`: reconciled historical Phase 1 checklist.
- `docs/entsoe-operationalization-checklist.md`: ENTSO-E reliability checklist.
- `docs/gas-implementation-checklist.md`: ENTSOG gas implementation checklist.
- `docs/governance/iam-framework.md`: documentation-only Energy Lakehouse IAM
  implementation checklist with illustrative trust, identity, Lambda
  execution-role, and Lambda resource-policy examples for SAP-C02 revision.
- `docs/entsog-gas-build-plan.md`: time-budgeted ENTSOG gas build tracker.
- `infra/terraform/lakehouse/README.md`: Terraform rebuild path with S3 remote backend and optional data bucket creation.
- `docs/dashboard-ia-spec.md`: React dashboard redesign direction.
- `docs/target-operating-model.md`: high-level target operating model for the
  completed platform vision.
- `docs/interview-demo-talking-points.md`: concise current-state pitch for
  Solution Architect interviews and demos.
- `docs/phase-10-dashboard-implementation.md`: completed Phase 10 dashboard
  implementation checklist and project plan.
- `docs/phase-11-dashboard-filters.md`: completed deterministic dashboard
  filter wiring phase.
- `docs/phase-12-dashboard-hosting-foundation.md`: optional CloudFront/static
  dashboard delivery foundation.
- `docs/phase-13-dashboard-hosting-publish-runbook.md`: publish/runbook proof
  for dashboard build artifacts, S3 sync commands, CloudFront invalidation,
  and evidence capture.
- `docs/phase-14-dashboard-hosting-live-apply-evidence.md`: conservative
  preflight, Lambda reconciliation evidence, proof commands, safety decision,
  and rollback path for live dashboard hosting evidence.
- `docs/phase-17-managed-ai-refresh-preflight.md`: managed AI refresh
  preflight and Bedrock-first decision with deterministic fallback.
- `docs/phase-17b-controlled-bedrock-invocation-preflight.md`: read-only
  model-access, cost, IAM, and go/no-go decision for first live Bedrock
  invocation.
- `docs/phase-8-aws-ai-insight-orchestration.md`: completed plan and checklist
  for AWS AI insight orchestration.
- `docs/phase-8-operational-runbook.md`: manual run, proof, failure drill, and
  demo commands for Phase 8.
- `docs/phase-9-terraform-import-hardening.md`: completed Terraform import and
  operating hardening tracker.
- `docs/demo-walkthrough.md`: concise demo script for the CloudFront-hosted
  dashboard, local fallback, and live orchestration story.
- `docs/news-dashboard-merged-execution-model.md`: 4-week news + AI + dashboard expansion plan.

## Diagrams

- `diagrams/target-operating-model.mmd`: high-level target operating model
  after the planned phases are complete.
- `diagrams/target-operating-model.svg`: rendered target operating model.
- `diagrams/target-aws-service-architecture.mmd`: target AWS service
  architecture with ingestion, lakehouse, AI orchestration, validation, and
  public dashboard delivery.
- `diagrams/target-aws-service-architecture.svg`: rendered target AWS service
  architecture.
- `diagrams/target_aws_service_architecture_icons.py`: Python `diagrams`
  source for the AWS-symbol version of the target service architecture.
- `diagrams/target_aws_service_architecture_icons.png`: rendered AWS-symbol
  target service architecture for interview and walkthrough use.
- `diagrams/target-aws-operations-control-plane.mmd`: target AWS operations
  control-plane view with Terraform, IAM, schedules, observability, alerts,
  budgets, and evidence.
- `diagrams/target-aws-operations-control-plane.svg`: rendered target AWS
  operations control-plane view.
- `diagrams/architecture.mmd`: compact current architecture.
- `diagrams/architecture.svg`: rendered compact current architecture.
- `diagrams/architecture_overview.png`: historical lakehouse overview diagram
  showing disabled schedules and Phase 8 orchestration, private audit/failed
  paths, and public dashboard JSON; predates managed AI schedule enablement.
- `diagrams/flow_diagram.png`: rendered current data-flow diagram with Elexon,
  ENTSO-E, and ENTSOG raw-to-curated paths.
- `diagrams/news-dashboard-high-level.mmd`: high-level current-state diagram
  for news + AI orchestration + dashboard.
- `diagrams/news-dashboard-high-level.svg`: rendered high-level current-state
  diagram.
- `diagrams/news-dashboard-detailed.mmd`: detailed current-state diagram with
  trust boundaries, enabled managed AI scheduling, separate disabled energy
  ingestion scheduling, validation gates, and failure paths.
- `diagrams/news-dashboard-detailed.svg`: rendered detailed current-state
  diagram.

Regenerate diagram assets after editing sources:

```bash
npx --yes @mermaid-js/mermaid-cli -i diagrams/target-operating-model.mmd -o diagrams/target-operating-model.svg
npx --yes @mermaid-js/mermaid-cli -i diagrams/target-aws-service-architecture.mmd -o diagrams/target-aws-service-architecture.svg
npx --yes @mermaid-js/mermaid-cli -i diagrams/target-aws-operations-control-plane.mmd -o diagrams/target-aws-operations-control-plane.svg
npx --yes @mermaid-js/mermaid-cli -i diagrams/architecture.mmd -o diagrams/architecture.svg
npx --yes @mermaid-js/mermaid-cli -i diagrams/news-dashboard-high-level.mmd -o diagrams/news-dashboard-high-level.svg
npx --yes @mermaid-js/mermaid-cli -i diagrams/news-dashboard-detailed.mmd -o diagrams/news-dashboard-detailed.svg

brew install graphviz
.venv/bin/python -m pip install diagrams
.venv/bin/python diagrams/flow_diagram.py
.venv/bin/python diagrams/architecture_overview.py
.venv/bin/python diagrams/target_aws_service_architecture_icons.py
```

## Archived Documentation

Older completed plans and demo artifacts have been moved to `docs/archive/`:

- `closeout-summary.md`
- `dashboard-wireframe-overview.html`
- `demo-checklist.md`
- `four-week-project-plan.md`
- `project-plan.md`

These are historical references, not the current delivery path.

## Current Delivery Priorities

1. Use the SAP-C02 readiness tracker as the delivery control document.
2. Keep SAP-C02 preparation closed after the confirmed 2026-08-29 pass and use
   the Energy Data Lakehouse for the AWS Startup Solutions Architect interview
   assignment and technical discussion.
3. Preserve the existing scheduled managed workflow, hosted dashboard, SNS
   alerting, schema/fallback boundaries, and AWS Budget as the verified current
   baseline.
4. Govern the active interview-linked AI orchestration work through ADRs 0006
   and 0007 plus
   `docs/planning/ai-orchestration-architecture-decision-register-20260830.md`.
   Architecture and evaluation precede implementation.
5. Use the completed P1 evaluation contract, then create the smallest P2 corpus
   and evidence contracts through
   `docs/planning/ai-orchestration-p2-corpus-evidence-contract-plan-20260901.md`.
   WP1's inventory and selection/exclusion decision, WP2's authority/access
   matrix, WP3's freshness/version/conflict rules and WP4's structured-evidence
   contract and WP5's document-evidence contract are complete. WP6's strict
   corpus-manifest and exclusion-contract package is also complete. WP7's exact
   28-case set, 7/7/14 split, separate holdout gold and explicit evidence,
   freshness, conflict, safety and scoring assertions are complete. WP8's
   schema/cross-file semantic validators and nine reason-checked negative
   mutations pass, and the P2 decision is advance. Begin the bounded P3 local
   retrieval benchmark only after explicit continuation; do not select a
   generation model, managed knowledge-base service or deployment topology
   first.
6. Advance only when the preceding evidence gate passes, and stop once the
   smallest design or local proof materially strengthens the interview case.
7. Keep dashboard expansion, DNS/ACM, containers, deep EKS, complex REMIT,
   unrelated portfolio polish, and open-ended AI platform work deferred.
8. Do not make live AWS changes without explicit task-specific approval,
   prechange evidence, validation, cost, blast-radius, and rollback boundaries.

## Historical Phase 17 Operating Constraints

The numbered constraints below preserve the decisions that governed the Phase
17 rollout. They are historical evidence, not the current delivery sequence.

1. Use `PLANS.md` as the Phase 17 delivery record.
2. Keep the React dashboard focused on approved snapshot JSON, URL-backed
   filters, and explicit publish evidence.
3. Keep local and AWS orchestration proof paths reproducible with schema
   validation and failure checks.
4. Keep Phase 8 manual orchestration proof reproducible and schedule-disabled.
5. Keep the CloudFront-hosted dashboard demo path reproducible, including the
   weekly snapshot and explicit unavailable state.
6. Keep managed AI refresh behind the selected provider adapter and schema
   validation gates.
7. Treat Phase 17D as evidence that validation gates protect the dashboard even
   when live model output is malformed.
8. Treat Phase 17E as the local hardening proof required before any second
   live Mistral call.
9. Treat Phase 17F as evidence that prompt/token-budget hardening is needed
   before any further live Mistral call.
10. Treat Phase 17G as the local proof boundary before any third live Mistral
    invocation.
11. Treat Phase 17H as evidence that root-wrapper handling needs local
    hardening before any further live Mistral call.
12. Treat Phase 17I as the local proof boundary before any fourth live Mistral
    invocation.
13. Keep Phase 17J execution separate from the preflight decision: one call
    only after explicit approval, no retry, no dashboard publish.
14. Treat Phase 17J execution as evidence that nested schema-field hardening is
    needed before any further live Mistral call.
15. Treat Phase 17K as the local schema-field proof boundary before any fifth
    live Mistral invocation.
16. Keep Phase 17L execution separate from the preflight decision: one call
    only after explicit approval, no retry, no dashboard publish.
17. Treat Phase 17L execution as evidence that local object-shape hardening is
    needed before any sixth live Mistral call.
18. Treat Phase 17M as the local object-shape proof boundary before any sixth
    live Mistral invocation.
19. Keep Phase 17N execution separate from the preflight decision: one call
    only after explicit approval, no retry, no dashboard publish.
20. Treat Phase 17N execution as evidence that managed Mistral can produce
    schema-valid `ai_insight_v1`, while dashboard publication remains blocked.
21. Treat Phase 17O as the boundary that separates validated payload capture,
    dashboard publish, and managed workflow deployment.
22. Treat Phase 17P as evidence that a public-safe managed AI payload can be
    captured before any dashboard publication decision.
23. Treat Phase 17Q as evidence that dashboard publish also needs
    public-link readiness, not just schema validity.
24. Treat Phase 17R as the local source-link proof boundary before any managed
    AI dashboard publish decision.
25. Treat Phase 17S as a decision boundary only; publishing requires explicit
    execution approval.
26. Treat Phase 17S execution as the live managed AI dashboard publish proof;
    managed workflow deployment remains separate.
27. Treat Phase 17T as the read-only hosted-demo verification boundary after
    managed AI dashboard publication.
28. Treat Phase 17U as the preflight boundary before any managed workflow
    deployment; the deployed workflow still routes through deterministic merge.
29. Treat Phase 17V as the plan-only Terraform/IAM delta boundary; managed
    workflow routing remains disabled unless explicitly approved later.
30. Treat Phase 17W as the deployment decision boundary; managed workflow
    deployment is a go-candidate, not an apply-by-default state.
31. Treat Phase 17W execution as the controlled Terraform apply that switches
    workflow routing to managed mode while keeping schedules disabled.
32. Treat Phase 17X as the managed workflow smoke decision boundary; the smoke
    is publish-capable and still requires explicit execution approval.
33. Treat Phase 17Y as evidence that managed workflow routing reaches the
    managed merge state but the live Lambda package needs refresh before retry.
34. Treat Phase 17Z as the Lambda package refresh preflight; the rebuilt
    package contains `MergeAiInsightManaged`, but apply requires explicit
    approval.
35. Treat Phase 17Z execution as the Lambda package refresh proof; it does not
    authorize an automatic second managed workflow smoke.
36. Treat Phase 17AA as the managed workflow second-smoke decision boundary;
    execution remains explicit-approval only because success can publish the
    dashboard snapshot.
37. Treat Phase 17AA execution as the first successful managed workflow smoke;
    schedule enablement remains a separate operating decision.
38. Treat Phase 17AB as read-only hosted-demo verification after the managed
    workflow snapshot publish; it found source-label sanitization drift that
    must be fixed before any repeated managed workflow run or schedule
    enablement.
39. Treat Phase 17AC as local source-label sanitization proof; deploying that
    fix into Lambda, running another workflow smoke, or publishing a new
    snapshot remains a later explicit decision.
40. Treat Phase 17AD as a no-go decision for immediate publish/deploy; the
    next safe boundary is Lambda package refresh preflight with CloudFront and
    managed Bedrock IAM preserved.
41. Treat Phase 17AE as Lambda package refresh preflight only; it proves the
    rebuilt package and safe plan but does not authorize automatic apply,
    workflow smoke, schedule enablement, or dashboard publish.
42. Historical Phase 17 boundary: defer DNS, ACM, alarms, schedules, repeated
    live model invocation, and OpenClaw until a phase explicitly targets those
    operating boundaries. Later phases verified scheduled Bedrock operation;
    ADR 0007 rejects OpenClaw/ECS for the current target.

## Notes

- Elexon base URL: `https://data.elexon.co.uk/bmrs/api/v1` (no API key).
- ENTSO-E requires registration and an API token stored in SSM or Secrets Manager.
- ENTSOG is public; the current gas proof uses a four-point seed and the `Physical Flow` plus `Allocation` indicators.
- ADR 0007 selects Bedrock as the managed model boundary, retains Step
  Functions/Lambda orchestration, rejects OpenClaw/ECS, and keeps LangGraph
  conditional on a proven stateful-agent requirement.
- Phase 8 still proves orchestration, validation, and publish controls through
  deterministic workflow logic; the live dashboard snapshot has separately
  published a managed Bedrock/Mistral evidence payload.
- Phase 17U keeps managed workflow deployment blocked until the Terraform/IAM,
  Lambda environment, Step Functions routing, rollback, and failure-path delta
  is reviewed plan-only.
- Phase 17V models that delta behind an opt-in Terraform switch and captures
  both an isolated managed plan and deterministic rollback plan; no deployment
  has occurred.
- Phase 17W records the managed workflow deployment as a go-candidate only;
  execution still requires explicit approval, CloudFront preservation, and
  schedules disabled.
- Phase 17W execution applied the managed workflow Terraform delta; the
  state-machine now routes to managed AI, but no live workflow execution or
  schedule enablement has occurred.
- Phase 17X records managed workflow smoke execution as a go-candidate only;
  it is publish-capable and needs rollback evidence before any run.
- Phase 17Y ran one manual managed workflow smoke; it failed safely before
  Bedrock because the deployed Lambda package did not recognize
  `MergeAiInsightManaged`, and the dashboard snapshot remained unchanged.
- Phase 17Z rebuilt the local Terraform Lambda package and proved it contains
  `MergeAiInsightManaged`; the package refresh remains an explicit apply
  boundary before any second managed workflow smoke.
- Phase 17Z execution refreshed the deployed Lambda package and left schedules
  disabled, dashboard unchanged, and Terraform at no-change.
- Phase 17AA confirms a second managed workflow smoke is a go-candidate, but
  does not run it; rollback-first evidence and explicit approval remain
  required.
- Phase 17AA execution ran one successful managed workflow smoke, published the
  managed workflow dashboard snapshot, and kept the EventBridge schedule
  disabled.
- Phase 17AB read-only checks verify the hosted dashboard, latest workflow
  snapshot, immutable workflow snapshot, schema validity, recent execution
  state, and schedule-disabled posture; they also find that managed workflow
  source labels still need public-surface sanitization.
- Phase 17AC locally proves managed workflow source-label sanitization:
  private lake references no longer appear in dashboard source labels, while
  date context and the safe `dashboard-data.json` URL are retained.
- Phase 17AD confirms the local sanitizer is not yet in the deployed Lambda
  package and blocks immediate publish/deploy until a package-refresh preflight
  proves a safe Terraform plan.
- Phase 17AE rebuilds the local package with `source_label_context` and
  captures a preserved root plan with no destroys; applying that package remains
  a separate controlled execution boundary.
- Phase 17AE execution applies the refreshed package through the normal root
  plan; the live Lambda hash now matches the sanitizer package while schedules,
  Step Functions executions, and dashboard content remain unchanged.
- Phase 17AF confirms the refreshed package is live and the workflow remains
  publish-capable; a post-refresh smoke is a separate explicit-approval
  execution boundary with rollback and source-label checks.
- Phase 17AG proves the refreshed deployed package can publish a valid managed
  workflow snapshot with sanitized source labels. The S3 latest object changed,
  but the normal CloudFront latest path initially remained on the cached Phase
  17AA snapshot, so cache verification remains separate.
- Phase 17AH confirms that cache state: the immutable Phase 17AG path is
  healthy, but the normal CloudFront latest path remains stale, so any
  invalidation or wait/recheck choice is a separate decision.
- Phase 17AI chooses the controlled invalidation path as the go-candidate
  because the latest S3 object is already correct and the active CloudFront
  policy can keep the stale latest response cached for the default TTL.
- Phase 17AJ resolves the cache by invalidating only
  `/dashboard_snapshot_v1.json`; latest and immutable CloudFront snapshot paths
  now serve the same Phase 17AG payload.
- Phase 17AK confirms the post-cache demo state is healthy end to end and
  leaves schedule enablement or further operating changes as separate
  decisions.
- Phase 17AL decides to preserve the proven manual operating posture and moves
  any schedule enablement toward a separate decision-only preflight.
- Phase 17AM completes that schedule enablement preflight and keeps schedule
  enablement blocked until failure notification and stop controls are
  evidenced.
- Phase 17AN captures that failure notification and stop-control preflight:
  adding the accepted email receiver is a narrow Terraform candidate, but it
  still requires explicit apply, mailbox confirmation, and a test publish.
- Phase 17AN execution applies that email subscription and sends one test
  publish, but the mailbox receives unsubscribe confirmations instead of the
  test alert, so the next state must correct the subscription path before any
  schedule discussion resumes.
- Phase 17AO decides that the correction should be Terraform-managed rather
  than a mailbox `Resubscribe` click: replace the single SNS email subscription
  only after explicit approval, keep schedules disabled, and verify a real
  alert before schedule enablement is reconsidered.
- Phase 17AO execution replaces the subscription under Terraform, observes
  one confirmed SNS subscription, sends one test alert, and confirms operator
  mailbox receipt; the next state rechecks schedule enablement readiness.
- Phase 17AP completes that readiness recheck without applying anything:
  schedule enablement remains a separate explicit execution decision.
- Phase 17AQ completes that explicit execution decision: the EventBridge
  schedule is now enabled, Terraform is clean afterward, and the next boundary
  observes the first scheduled run read-only.
- Phase 17AR completes that read-only observation: three scheduled runs have
  succeeded since `2026-06-08T07:30:00Z`, failed-artifact evidence is empty,
  SNS remains confirmed, the dashboard reflects scheduled publication, and
  Terraform is still no-change.
- Phase 17AS completes a budget alarm preflight: account-level budgets already
  exist, no project CloudWatch billing alarm path is evidenced, and a
  Terraform-managed `$1` monthly service-filtered AWS Budget is the narrow
  go-candidate for a separate apply.
- Phase 17AT applies that budget guardrail only: Terraform creates the
  service-filtered `$1` monthly AWS Budget, notifications verify as `OK`, the
  accepted email is subscribed, and postapply Terraform is no-change with the
  budget flag preserved.
- Phase 17AU completes continued scheduled observation with the budget
  guardrail in place: the first post-guardrail scheduled run on
  `2026-06-11T07:30:00Z` succeeds, the June 12 scheduled run also succeeds,
  S3 latest plus immutable dashboard snapshots publish, failed-artifact
  evidence remains empty, SNS and budget notifications stay healthy, and
  Terraform is still no-change.
