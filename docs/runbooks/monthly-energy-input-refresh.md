# Monthly energy input refresh

## Purpose and boundary

Maintain the existing GB managed-AI baseline with a recent snapshot. This
supports the SAP-C02 tracker's Lakehouse reliability and cost controls, including
Domain 3 continuous improvement. This does not start P3 or expand the UI.

The owner requested a live input refresh and a monthly cost estimate on
2026-10-13. A monthly recurring schedule is a separate, proposed step; it has
not been enabled by this runbook. The existing daily AI schedule does not
refresh the underlying market data.

## Required sequence

1. Read `AGENTS.md`, `handover.md` and the readiness tracker. Verify workload
   account `[redacted-account]` and region `eu-west-2`. Obtain authorization for the
   current AWS-changing slice, or use a previously authorized recurring scope.
2. Preserve the lake input at `dashboard/dashboard-data.json` and public UI
   input at `dashboard-data.json`, their S3 version IDs, and the current
   `dashboard_snapshot_v1.json`. Preserve the existing curated partition
   metadata and confirm lake-bucket versioning before ETL overwrites.
3. Invoke `energy-market-elexon-ingest` with an explicit recent settlement date,
   rather than its unspecified current-day default. Check the actual JSON
   response: HTTP 200 alone does not prove complete ingestion. It can return
   `partial` when ENTSO-E or ENTSOG fails. Validate the GB demand/price raw
   objects, timestamps, settlement dates and coverage before publication.
4. Run the existing `energy-market-etl-raw-to-parquet` job with a ten-minute
   per-run timeout. It has two G.1X workers and Glue 4.0. The existing script
   reads all stored raw history and dynamically overwrites corresponding
   electricity/gas partitions; it is not a one-day incremental ETL. Preserve
   S3 version-based recovery for those outputs. Do not change its IAM or script
   as part of a routine refresh.
5. Wait for `SUCCEEDED`. Register only the new GB date partition using the
   existing table's StorageDescriptor and the verified output location. Reuse
   `curated_dataset_electricity_e4e5001aa3d13e5189281de35cbc1cb9` in
   `energy_market_lake`. Avoid a broad crawler when schema has not changed.
6. Generate a candidate dashboard JSON with the existing script, writing only
   to a private temporary directory:

   ```bash
   AWS_PROFILE=default python3 scripts/generate_dashboard.py \
     --region eu-west-2 \
     --bucket "$LAKE_BUCKET" \
     --output-file /private/tmp/energy-refresh/dashboard.html \
     --output-json /private/tmp/energy-refresh/dashboard-data.json
   ```

7. Before upload, check metadata.latestDate against the requested date, ensure
   prices and demand are finite and present, and validate `build_energy_input`
   against `energy_input_v1`. Check summary values against the new raw evidence;
   incomplete-day coverage must stay visible. Do not substitute today's
   timestamp for old facts or claim completeness from a schema pass.
8. Upload validated JSON to the authoritative lake key and the existing public
   UI key. Preserve their content-type and cache-control settings. Do not
   rebuild/redeploy frontend assets or invalidate CloudFront unless needed and
   within the authorized scope.
9. Start one normal managed workflow and verify `SUCCEEDED`, updated
   `energy_input.records[0].date`, contract-valid insight/snapshot, and exact
   energy reference identities. Record the job execution time, query scan
   bytes, run IDs, coverage and failures.

## Recovery

If candidate validation fails, retain the last known-good published JSON.
Restore the saved JSON or copy its previous S3 version if a publication
regression occurs. Restore the snapshot similarly. Use S3 prior versions and
preserved Glue partition metadata for any ETL/catalog regression; inspect the
specific affected partitions before recovery. Do not roll back unrelated AWS
resources or disable the daily AI schedule as an automatic side effect.

## Monthly estimate and limitations

Verified on 2026-10-13: London Glue 4.0 standard ETL costs $0.44 per DPU-hour.
With two G.1X workers, a three-minute run is
`2 × 3/60 × $0.44 = $0.044`. The last three successful runs took 171, 193 and
203 seconds: approximately $0.042–$0.050 for ETL. A ten-minute compute bound is
approximately $0.147 for one run, excluding other services and any separate
retries. The job's max_retries is zero.

For one monthly recent-day snapshot with direct partition registration,
small Athena scans, existing Lambda/S3/logging and one managed-AI validation
run, use an incremental planning range of **$0.05–$0.15 per month** and a
**$0.25 monthly allowance**. This is an estimate before tax/FX, not an invoice
or hard account-wide cap. It excludes the already-enabled daily AI workflow,
existing security/logging controls, unrelated account spend, new infrastructure
for automation and a full-month historical backfill. Data growth and future
ETL runtimes can increase it. Free-tier benefits are not assumed.

Monthly snapshots can be almost a month stale before the next refresh. They
do not satisfy the P3 evidence contract's 36-hour current structured-data gate
and do not provide complete month-long settlement history. If the goal is
current-market insight, discuss a daily data refresh and its separate budget.

Sources: [London Glue public price list](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSGlue/current/eu-west-2/index.json),
[Glue pricing](https://aws.amazon.com/glue/pricing/),
[Athena pricing](https://aws.amazon.com/athena/pricing/).
