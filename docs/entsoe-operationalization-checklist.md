# ENTSO-E Operationalization Checklist

Use this checklist to move ENTSO-E from partially implemented support into a dependable, repeatable part of the electricity pipeline.

## Goal

Make ENTSO-E ingestion, transformation, validation, and downstream use reliable enough to be treated as part of the stable electricity path.

## Recovery after the 20 December 2026 data gap

The 21 December read-only check found GB, FR, DE and NL configured on the
ingestion Lambda with an empty `ENTSOE_TOKEN`. The previous handler skipped
the entire source without a warning. The local repair reports partial ingestion
when zones are configured without credentials. An empty `ENTSOE_ZONES`
explicitly disables this source. A request failure is isolated to its dataset,
zone and date unless HTTP 401, 403 or 429 stops the remaining ENTSO-E calls.
Check the returned warnings and the actual keys even when Lambda returns 200.

1. Supply the token through the secure deployment environment as
   `TF_VAR_entsoe_token`. Terraform's check warns but does not block an apply.
   The existing Lambda environment design can retain secrets in state and
   saved plans. Keep both private. Do not paste credentials into evidence.
2. Review the lakehouse Terraform plan for the ingestion function and its
   environment. Resolve unrelated changes before any authorised deployment.
   The full demo script changes other infrastructure and is unnecessary here.
3. After deployment approval, follow the
   [refresh runbook](runbooks/monthly-energy-input-refresh.md) with one
   explicit date. Check both datasets per enabled zone against the prefixes
   below. Record missing series separately from rejected requests. Preserve
   prior versions before any ETL run.
4. Verify the ENTSO-E region and date partitions in Glue, then compare Athena
   timestamps, non-null load and price counts, and latest dates with raw XML.
   Registering only the GB Elexon partition does not expose new ENTSO-E data.
   Keep the live checklist open until this verification succeeds.

## Checklist

- [ ] Confirm a valid `ENTSOE_TOKEN` is available in the runtime environment.
- [ ] Confirm the configured ENTSO-E zones are correct for the project scope (`GB`, `FR`, `DE`, `NL`).
- [ ] Re-run raw ENTSO-E ingestion and confirm `actual_load` XML files land in the expected S3 paths.
- [ ] Re-run raw ENTSO-E ingestion and confirm `day_ahead_prices` XML files land in the expected S3 paths.
- [ ] Confirm raw file sizes are non-zero for each enabled zone and date.
- [ ] Improve visibility of ENTSO-E failures so skipped zones and failed dates are easy to diagnose from logs and evidence.
- [ ] Verify Glue ETL correctly parses ENTSO-E actual load XML into curated electricity records.
- [ ] Verify Glue ETL correctly parses ENTSO-E day-ahead price XML into curated electricity records.
- [ ] Verify the ETL join between ENTSO-E load and price data behaves correctly when one side is missing.
- [ ] Verify curated electricity contains ENTSO-E rows for all enabled regions after ETL.
- [ ] Verify Athena queries return ENTSO-E price and load outputs as expected.
- [ ] Verify dashboard generation includes ENTSO-E-derived market context panels and quality signals.
- [ ] Add or improve evidence capture for ENTSO-E-specific raw counts, curated counts, and latest available dates.
- [ ] Update README or setup notes if the real ENTSO-E operational path differs from the current wording.

## Validation Targets

- Raw S3 prefixes:
  - `raw/source=entsoe/dataset=actual_load/zone=<zone>/date=YYYY-MM-DD/payload.xml`
  - `raw/source=entsoe/dataset=day_ahead_prices/zone=<zone>/date=YYYY-MM-DD/payload.xml`
- Curated output:
  - `curated/dataset=electricity/source=entsoe/region=<region>/date=YYYY-MM-DD/`
- Athena/table expectations:
  - `source = 'entsoe'`
  - populated `demand_mw`
  - populated `day_ahead_price_eur_mwh`

## Done Gate

ENTSO-E is operationalized when all enabled regions ingest reliably, ETL produces curated electricity rows consistently, Athena validation passes with ENTSO-E source coverage, and dashboard outputs reflect ENTSO-E data without manual repair.
