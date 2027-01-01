# Post-trade migration lab

Local workstream on feature/local-post-trade from cc99745. Domain 4 migration
assurance and Domain 3 recovery evidence. Preserve the weekly publication,
open expenditure reconciliation, and all existing uncommitted changes.
No release, external submission, AWS calls or spend.

## Plan and baseline

0. Baseline verified. CI uses unittest discovery (15 local passes including
   the pending ENTSO-E test). A temporary copy of dashboard-ui builds with
   npm run build. Sibling gb-solar-ppa-demo passes 49 unittest cases.
1. Capture one solar agreement and linked swap, replay and amend.
2. Reuse interval economics and check independent values.
3. Reconcile opening value, settlement, closing value and attribution.
4. Map assessed scenarios to local messages. Flag unavailable specifications.
5. Prove rejects, corrections, restart and accepted content on power first.
6. Expand to gas and power, local curated data and functional dashboard.
7. Compare independent references, document limitations and recovery.

The existing scripts/generate_dashboard.py, dashboard-ui/src/App.tsx and
infra/terraform/lakehouse/{lambda,stepfunctions,glue,athena,s3}.tf remain
the production boundary. ENTSOG physical flow and allocation are unsuitable
as forward prices. The candidate SAP source still has permission and unit
checks outstanding. Use labelled synthetic curves for both commodities.

Sibling inventory relative to the lake root under ../gb-solar-ppa-demo/
includes ppa_mc.py value_contract, wind_ppa.py value_wind_ppa,
results/ and wind_results/ half_hourly_diagnostics.csv, run_summary.json,
calibration/, visualize_ppas.py build_comparison, presentation_template.html
and visualizations/ppa_comparison.html. No notebook required. NumPy, pandas,
SciPy and matplotlib stay in that environment. Preserve seed 42 two-year
simulation and its original GBP 60 solar assumption separately from the
GBP 65 deterministic case.

## Run the demonstration

From the lake root use Python 3.11+ with system time zones, the existing
dashboard dependencies (npm ci in dashboard-ui for a fresh checkout),
and the sibling environment and comparison file listed above.
Set PPA_ROOT to override the sibling location. Only the preview needs it.

```bash
bash scripts/posttrade_preview.sh
```

Open [the local portfolio](http://127.0.0.1:4173/?posttrade).
The script prints its temporary workspace, builds in a copy, serves only
dist on loopback and stops on Ctrl-C. Use --build-only to skip the server.
The normal build omits the demo. No changes to the existing market feeds.
The market tab uses its existing data and fallback behaviour.

1. Compare the GBP 490.25 daily gain with GBP 84.25 for power and GBP
   406 for gas. Opening MtM of −325 rolls to 298.90. Add −133.65 of
   realised value to the 623.90 change in MtM. No residual remains.
2. Select power. Expand H. Increasing the second swap block from two to
   three MWh gives another 1 × (70 − 75) = −5 GBP. Inspect S generation,
   the original comparison and the separately rerun two-year references.
3. Select gas. Compare NBP winter and summer. January has 90 MWh indexed
   purchases and 50 MWh hedged, leaving 40 MWh exposed. TTF has a separate
   EUR fixed position. Return to Portfolio for the missing UTI rejection,
   successful second attempt and eleven accepted obligations.
4. Recreate the failure below. Inspect attempts.json after the intentional
   interruption, then rerun. Compare the two snapshots, the manual
   [reference](../../energy_market/posttrade/legacy.json), exceptions.json
   and manifest.json. Never consume a dataset without its complete manifest.

```bash
run_dir=$(mktemp -d)
python3 -m energy_market.posttrade.demo "$run_dir" --interrupt
# Expected InterruptedError after the first rejection. Resume in the same directory.
python3 -m energy_market.posttrade.demo "$run_dir"
```

## As built

```mermaid
flowchart LR
  E[Legacy CSV and power events] --> R[Raw JSON]
  R --> H[Validated history and as-of state]
  H --> Q[Quarantine]
  H --> T[Transaction messages]
  H --> V[Two dated valuations]
  S[Synthetic curve and FX bundles] --> V
  V --> P[P&L bridge]
  P --> G[Independent financial comparison]
  G --> U[Valuation messages]
  U --> A[Local repository journal]
  T --> A
  A --> C[Content and obligation comparison]
  C --> D[Curated JSON and complete manifest]
  D --> B[Local dashboard]
  W[Sibling solar and wind models and comparison] --> B
```

## Data dictionary and conventions

- trades.py seeds S and H plus a duplicate and an amendment. portfolio.py
  imports seven more records from legacy.csv. Fixed input order and values
  replace random sampling. Use portfolio(scale) for volume tests. Only scale
  one has migration references. Raw rows retain MWh and native currency/MWh.
  Trade and version identify a full replacement. Source identifies a replay.
  Agreement, entity, book, counterparty, linked trade, hub, direction,
  instrument, price, delivery and interval-end frequency travel with each row.
  Executed is event time, recorded is knowledge time and effective drives
  business state. Replay sorts eligible versions, rejects gaps and conflicts
  and preserves closed history. A roll closes one identifier and opens another.
- Sample dates are 5 and 12 January and 12 July 2027. The two daily cuts
  are 05:00 UTC on 5 and 6 January. Each price vector contains one value
  per block. The first becomes a realised fixing at close. Remaining values
  are forwards. Synthetic A and B each bind prices, basis, forecasts, discount
  and EUR/GBP. At most one observation per hub/block by construction.
  Market age must be under 24 hours and never negative. Profile overrides
  for S and G update forecast MWh. Otherwise use the contract profile.
- Power uses a local noon half-hour, MWh = MW × 0.5. Gas starts at
  05:00 London or 06:00 Amsterdam with local next-day end. The conversion
  helper assumes 0.0293071 MWh/therm and divides pence/therm by 2.93071
  for GBP/MWh. Raw import accepts MWh only. These are sampled blocks.
  The two full years belong to the separate sibling simulations.
- value.py ports the existing interval settlement, capture and ACT/365F
  discount logic. The preview also calls both original Python models with
  64 paths each. Physical cost is quantity times fixed price or index plus
  premium. Replacement uses market. Realised physical value measures savings
  against replacement. Financial buys receive index and pay strike, sells
  reverse this. H and T lock part of fixed procurement resale value. N
  offsets indexed gas cost. V covers part of a three MWh German open load.
  Coverage divides offsetting signed MWh by price exposure within hub/date.
  Demand is supply-sized elsewhere. Never aggregate physical books.
- Remaining MtM discounts each spread at (1 + annual rate) to the power
  of negative elapsed years. The manual cases use zero rates. Capture is
  volume-weighted price divided by no additional factor. Capture rate uses
  the arithmetic block price. Undefined ratios display a dash. Gas has neither.
  EUR translates at 0.80 then 0.85 GBP. Convert cash at close.
- Explain reprices in order of curve, basis, generation or gas volume,
  passage of time and rates, FX and lifecycle. Profile changes include
  shape. Interactions belong to the later factor. Residual above half a
  penny blocks completion. One example is N with opening value
  60×(28−30) + 50×(31−30) + 20×(26−30) = −150.
  Closing value is 50×5 − 20×2 = 210 and settlement is zero.
  This is a fixed two-cut exercise. Arbitrary closeout payments and
  retroactive settlement repricing require separate history and are blocked.
- See [reporting evidence](reporting.md) for the scoped rules.
  A failed valuation leaves event processing intact. The local simulator
  accepts at most three attempts per obligation. A failed comparison holds
  publication. Use a fresh directory for changed input. Keep prior snapshots
  until review. Single writer only, with atomic file replacement.

## Migration decision and rollback

The legacy system retains execution. Freeze an extract and its event
watermark, compare each trade's native opening, close, realised amount and
GBP P&L against independent arithmetic, then compare each ordered action,
version and accepted payload. Require exact identities, no missing or extra
items, differences within 0.005 currency units and successful restart.
For a mismatch keep the legacy reader active, inspect quarantine and exceptions,
correct the source or mapping, replay in isolation and repeat the comparison.
For a failed switch restore the prior complete manifest and replay the retained
events from the watermark. The demo exercises shadow comparison and recovery.
No live switch or production rollback was attempted.

```mermaid
flowchart LR
  R[Proposed immutable S3 prefix] --> L[Python Lambda validation]
  L --> T[Independent event processing]
  L --> V[Daily Step Functions valuation]
  V --> C[Reconciled S3 curated prefix]
  T --> C
  C --> G[Glue and Athena]
  C --> D[Dashboard snapshot]
```

Prefer batch files and separate event and valuation triggers for this small
workload. Streaming or permanent clusters add operating cost without a
measured latency need. Revisit partitioned compute if a full interval book
exceeds the tested memory or time budget. No infrastructure created.
Local incremental AWS spend is zero. At 128 KiB per run, 30 daily runs
would be about 3.75 MiB before replication and logs. Future costing must
include retention, S3 requests, Lambda GB-seconds, state transitions,
catalogue, scanned bytes, monitoring and delivery at approved regional rates.
No cloud price estimate or release authority is implied.

## Acceptance record and next action

Verified locally on 1 January 2027. Python 3.14.6, pytest 9.2.0,
coverage 7.18.1, Node 24.18.0, Vite 8.0.10. Install pytest and coverage in
a test environment alongside requirements-dev.txt. CI adds the offline
pytest folder. Browser smoke requires Playwright and Chromium in the test
environment. No AWS tests requested or run.

```bash
python -m unittest discover -s tests
python -m coverage run --branch --source energy_market.posttrade -m pytest -q tests
python -m coverage report
bash scripts/posttrade_preview.sh --build-only
# Substitute the printed workspace for WORK.
python scripts/check_posttrade_ui.py "$WORK/ui/dist"
```

[Captured test output](verification.txt) records 47 passes including 15
existing tests and 32 post-trade cases. Combined branch and statement
coverage is 93%. No failures or skips. Run 8f40d2ce0527f0a9 used nine trades,
eleven input rows and twelve submission attempts. A resumed CLI run produced
byte-identical curated JSON to the clean preview. One local restart measured
0.05 seconds and about 24 MiB peak RSS. These are observations on tiny
fixtures. Default and preview builds passed in isolated copies. Chromium
passed portfolio, gas, power, comparison chart, mobile overflow and blocked
manifest checks. The normal build excluded demo bundles.

| Phase and requirement | Evidence in tests/posttrade/test_workflow.py unless stated | Local status |
| --- | --- | --- |
| 0 R01 | unittest, sibling tests, isolated builds | Passed |
| 1 R02 R03 | test_import, test_lifecycle, test_roll, test_quarantine | Passed |
| 2 R04 | test_power_golden, test_virtual, test_bad_market | Passed |
| 3 R05 | test_new_and_restatement, test_fx_and_profiles, test_gas | Passed for two cuts |
| 4 R06 | test_contract_codes, test_reporting, test_reporting_gas | Demo subset passed, external conformance unverified |
| 5 R07 | test_delayed_ack, test_retry_limit, test_blocked | Passed locally |
| 6 R08 R11 | test_days, test_gas, scripts/check_posttrade_ui.py | Passed for sampled blocks |
| 7 R09 R10 | test_recovery, test_bad_financial_reference, verification.txt | Synthetic parity passed |

Next review the synthetic assumptions and reporting limits before considering
any expansion. Existing release, spend, commit and push gates remain closed.
