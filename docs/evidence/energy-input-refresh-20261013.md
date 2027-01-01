# Energy input refresh — 2026-10-13

## Authorization and tracker mapping

The owner requested: "Update the input data, how much will cost to refresh the
input data at least once a month". This authorizes the current bounded data
refresh. Recurring scheduling was not changed. This is maintenance of the
existing Lakehouse and managed-AI baseline, supporting tracker reliability,
cost controls and SAP-C02 Domain 3 continuous improvement. It does not start P3.

## Cause and scope

Read-only AWS evidence confirmed the daily AI schedule enabled but the daily
ingestion schedule disabled. The latest curated crawler run was in August.
The authoritative input is the lake bucket's `dashboard/dashboard-data.json`,
not that key in the dashboard bucket. Its prior version was
`xUxXZKzJ.YvtRpWGPW.4MGMMVtyBtKXK`, with metadata.latestDate `2026-08-21`.
The existing public UI input is `dashboard-data.json`; its prior version was
`szVewxrxhremRzsbIOKX2GC4jff.aN_U`. Both were saved privately before publication.

Account identity was verified as `[redacted-account]`, region `eu-west-2`.
The existing ingestion Lambda was invoked once with date `2026-10-12`.
Its response was `partial`: the required Elexon raw demand and price objects
arrived, but some ENTSO-E/ENTSOG calls failed. Demand contains 29 distinct
settlement periods; system prices contain 48. This refresh does not prove a
complete GB demand day or complete European feed coverage.

The existing Glue 4.0 ETL job ran on two G.1X workers, with a ten-minute
per-run timeout and no configured job retries. The live ETL script matched the
repository. It reads all raw history and dynamically overwrites corresponding
curated partitions. Lake-bucket versioning was verified enabled; prior object
versions provide a recovery path. No IAM, code, environment, schedule or model
settings were changed during this refresh.

ETL run `[redacted-job-run]`
returned `SUCCEEDED`, execution time 164 seconds. The new Elexon GB date
partition produced a 4,423-byte Parquet object. The partition was registered
directly using the existing Glue table's StorageDescriptor; no crawler was run.

## Publication and validation

The existing generator queried Athena and produced a validated candidate with
metadata.latestDate `2026-10-12`, asOf `2026-10-12 23:27:30 UTC`, peak demand
37,134 MW and price 133.57 GBP/MWh. Peak demand matched the raw ATL maximum;
the price matched the raw system-buy average over the joined demand settlement
periods to rounding tolerance. Metadata retains `29/48 settlement rows`.

The validated JSON was published to the authoritative lake key (new version
`SaPRId5cH6mPNsgT4S9J3GBfG.kB_cga`) and existing public UI key (new version
`aD0FfYW7I9y6UCkVU30Kd09kFqclc0mH`), preserving JSON content type and the public
key's no-cache setting. No frontend assets were rebuilt or deployed.

Verification execution `input-refresh-verification-20261013` returned
`SUCCEEDED` / `dashboard_snapshot_published` in 8.704 seconds for
`ai-insight-20261012T232751Z-[redacted]`. Its stored energy input exactly matched
the validated candidate. Stored energy input, AI insight and public snapshot
passed contract validation; every energy reference matched the input source,
non-null metric and exact source location. The prior snapshot was saved privately
before running the publishing workflow. `git diff --check` passed at completion.

## Cost estimate

The official London regional price list was checked on 2026-10-13:
Glue 4.0 standard ETL is $0.44/DPU-hour. The observed run's compute estimate is
`2 × 164/3600 × $0.44 = $0.04009`. This is calculated usage cost, not a settled
invoice. The previous three successful runs took 171, 193 and 203 seconds.
The eight refresh queries scanned 925,502 bytes in total, below Athena's
per-query minimum; approximately 80 MB billed scan volume is around $0.0004
at $5/TB. These query metrics were captured locally, not inferred from row count.

One recent-day snapshot refreshed monthly is estimated at **$0.05–$0.15/month**
incremental usage, with a **$0.25/month planning allowance** for ETL plus small
Lambda, Athena, S3/logging and one managed-AI validation run. Assumptions:
similar data volume/runtime, direct partition registration, small query scans,
no new fixed-cost infrastructure, no failed-run retries, before taxes and FX.
Existing daily AI inference and other account/security spend are excluded.
The allowance is not an enforced budget. Exact billed costs are not yet known.

This refresh adds one recent day; it does not backfill the missing weeks or
retrieve every settlement day in a month. Monthly snapshots may be nearly a
month old before refresh and do not satisfy P3's 36-hour current-data gate.

Sources: [London Glue price list](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSGlue/current/eu-west-2/index.json),
[Glue pricing](https://aws.amazon.com/glue/pricing/),
[Athena pricing](https://aws.amazon.com/athena/pricing/).

## Recovery and next step

Private prechange files and run metadata are under
`/private/tmp/energy-input-refresh-20261013`; temporary retention is not durable.
Restore prior dashboard-input versions if publication regresses, and use lake
S3 versions plus saved partition metadata for a specific ETL/catalog recovery.
Do not restore unrelated resources or disable existing schedules automatically.

Follow [the monthly refresh runbook](../runbooks/monthly-energy-input-refresh.md)
for a repeatable refresh. A monthly recurring schedule remains proposed, not
implemented. The tracker programme's next item remains P3 local retrieval
after explicit continuation; that transition has not occurred.

Current refresh and live validation are complete. Monthly automation would
require a short bounded plan covering ingestion, ETL completion, partition
registration, input regeneration and publication, plus failure handling. Merely
changing the ingestion cron would leave the downstream input stale. No monthly
schedule has been enabled, and no missing historical weeks were backfilled.
