# Scoped gas-price integration plan

Prepared: 25 December 2026. Status: **planning complete; source verification and
public-display permission pending; no implementation or deployment approved here**.

## Decision and bounded outcome

Conditionally select **National Gas Transmission System Average Price (SAP)** as
the first gas-price series. Present it as **GB Gas — System Average Price (SAP)**,
with a daily price and a trailing seven-complete-gas-day average. SAP is the
weighted OCM price for the gas day; it must retain that product identity. It is
not TTF, an NBP futures settlement, a retail tariff or an ENTSOG flow-derived price.
National Gas's own 2026 reporting labels SAP in **p/kWh**. Confirm the exact REST
catalogue item's unit before coding; retain the native value and optionally
convert to GBP/MWh using **1 p/kWh = 10 GBP/MWh**. No FX conversion is needed for
this chosen GB series.

This delivers a source-labelled gas-price comparison beside the existing GB
power view without pretending that EU flow points measure GB consumption or
that a shared chart establishes causal price relationships. Existing ENTSOG
flow/allocation restoration remains a separate maintenance task.

Tracker fit: existing Energy Lakehouse source-contract/publication reliability,
SAP-C02 continuous improvement, security/governance and cost evidence. It does
not reopen polished UI work, expand AI orchestration or advance P3. The immediate
migration close-out remains the **28 December scheduled observation → actual
spend review → scoped commit**. Do not delay or change that scheduled job to
implement this proposal.

## Source comparison and trade-offs

| Candidate | What it supplies | Access/publication evidence checked 25 Dec | Decision for this slice |
|---|---|---|---|
| National Gas SAP via Data Item REST API | GB OCM-derived daily System Average Price; native p/kWh subject to exact catalogue check | Official FAQ says REST is public without API token/authentication. Portal disclaimer requires prior written consent for reproduction. Developer portal rendered a CSS/loading error in the documentation reader; exact endpoint and item ID are not yet primary-source verified. | Preferred candidate: GB relevance and no credential/subscription setup indicated. Conditional on item/units/history and public-display consent. Do not declare it publication-ready or promise zero fees yet. |
| EEX NBP/TTF spot indices | Exchange gas indices; EEX Day EGSI is a volume-weighted day-ahead/weekend reference; EEX530 is a snapshot product with different methodology | Official product/index pages explain products. External use, including derived use, has licence requirements; public media display is a separate category. Exact proposed end-of-day module plus external/derived-use fee is not established. | Defer: useful if an actual NBP/TTF spot benchmark becomes mandatory, but no public-display/MA entitlement or all-in quote within the project ceiling is verified. Do not scrape delayed web prices as a substitute. |
| ICE NBP/TTF futures | Exchange futures by contract/delivery month, with expiry and roll handling | Official ICE product pages identify NBP and TTF. ICE Endex policy distinguishes redistribution, user consumption, derived data and API licensing. Applicable website redistribution quote not verified. | Defer: futures introduce a different product, licence cost and rollover semantics that do not solve the smallest daily gas-price gap. No free-display assumption from a visible quote page. |
| Existing ENTSOG Physical Flow/Allocation | Network energy flows/allocations, currently kWh/d | Live ingestion and catalogue contain these quantities only; no gas-price source or column | Retain for a separately labelled Gas — Flows & Allocations view. They cannot supply a gas price. |

Revisit the SAP choice if its reproduction permission is refused, its API lacks
sufficient relevant history, its quote exceeds the remaining budget, or the owner
specifically requires a TTF/NBP spot/futures benchmark instead of GB SAP. Select
another permitted source through a new comparison; never silently substitute
Henry Hub, a retail tariff, electricity prices or a different delivery product.

## Evidence and unresolved questions

Verified public sources are recorded in
`docs/evidence/gas-price-source-plan-research-20261225.json`.

- National Gas describes SAP as derived from OCM trades for the delivery day.
- The official FAQ says its REST APIs need neither a token nor authentication.
  Use current REST documentation, not a retired SOAP connector.
- The REST portal describes gas-day versus publication-time queries and a data
  catalogue. Catalogue mappings, exact endpoint/payload shape, units, publication
  lag, revision flags and limits need a bounded read-only proof.
- An external site mentions `PUBOB603` for SAP. This is a **discovery hint only**;
  do not hard-code it until National Gas's catalogue confirms its identity,
  period, unit and current status. No exact data URL is invented in this plan.
- National Gas's data disclaimer restricts reproduction without written consent.
  Public/API access does not establish public website or derived-chart rights.
  Confirm permission for storage/retrieval, public prices, seven-day averages,
  attribution, retention and revisions for energy.mixidility.com. An unrelated
  third party's permission does not establish this project's entitlement.
- No subscription was bought, account created, agreement accepted or provider
  contacted. A draft permission request is prepared separately, not sent.

## Proposed data contract (design, not an implemented schema)

Use a separate `gas_price_v1` contract rather than putting gas prices into the
existing electricity `system_buy_price_gbp_mwh` or `demand_mw` fields. A successful
record represents one accepted source item/product and gas day at an explicit
retrieval cutoff.

| Field | Required meaning and validation |
|---|---|
| `commodity` | Constant `natural_gas` |
| `source`, `source_item_id` | National Gas and the verified catalogue identifier; source allowlist |
| `market_area`, `product` | GB and `system_average_price`; preserve SAP identity, do not label it TTF/futures |
| `gas_day` | Source gas-day label, ISO date; distinct from observation/publication date |
| `delivery_start_utc`, `delivery_end_utc`, `source_timezone` | Exact gas interval and source timezone. Verify source metadata; do not copy power midnight boundaries. Test DST durations. |
| `observed_at_utc` | Source observation/publication timestamp **only if actually supplied** |
| `publication_time_status` | `provided` or `not_provided`; a missing source timestamp stays null rather than being invented from retrieval time |
| `retrieved_at_utc` | Actual UTC retrieval timestamp, separate from publication |
| `price_native`, `currency`, `native_unit` | Finite decimal price; GBP and verified p/kWh for selected SAP item. Negative values are not clipped automatically. Unknown units/products reject the record. |
| `price_gbp_mwh`, `conversion` | Optional decimal normalization; native p/kWh × 10, with explicit factor/method. Preserve native precision. |
| `source_revision`, `quality_status` | Use actual supplied revision/finality metadata; otherwise explicitly unknown. Never infer finality from elapsed time alone. |
| `source_reference`, `raw_version_id`, `raw_sha256` | Private immutable raw provenance, source request parameters and hash. Public output contains a safe source/attribution link, not private S3 paths or credentials. |
| `availability` | `available`, `missing`, `pending`, `rejected`, or `stale`, with a short reason; missing is never zero |

Proposed public `gas_price_profile_v1.json` has its own commodity/product/units,
source-date range, retrieved/publication metadata, daily observations, `ma7`,
availability and attribution. Keep it separate from power_profile/trends and the
AI insight schema. It can contain null observations with reason codes. Initial
scope excludes gas prices from the model bundle; model use would require its own
rights/privacy/grounding review.

## Source-day and moving-average semantics

1. Start with 14 gas days; retrieve a little extra bounded history if documented
   publication lag requires it. Preserve each gas-day interval and source revision.
2. Each day's SAP is already a source-defined weighted price. The seven-day line
   is an **arithmetic mean of seven consecutive complete daily SAP values**;
   it is not a volume-weighted seven-day traded price without matching volumes.
3. First six points and any window containing an unavailable/rejected day have
   null `ma7`. Weekends/holidays are real gas days, not forward-filled business
   dates. A week/weekend delivery contract from a different source must not be
   expanded into invented daily SAP values.
4. A documented latest revision at the retrieval cutoff wins; duplicate/conflicting
   records without a source-supported resolution are quarantined. Preserve prior
   raw versions and indicate when daily prices/averages change after a revision.
5. The Monday 07:30 UTC job may precede availability/finality of the latest gas
   day. Verify lag before enabling it. A pending day remains pending, or display
   an older actually available gas day with its own date. Never reuse the power
   date as if gas had been published, silently switch dates or add a retry schedule.
6. Gas and power remain separate charts/units. Any later alignment for analysis
   must explicitly normalize delivery intervals and cutoffs. No gas-power causal
   claim, correlation statistic or AI narrative is included in this slice.

## Proposed wiring and scope exclusions

Prefer a small tested `energy_market/gas_prices.py` adapter inside the existing
weekly orchestration Lambda, rather than another Lambda, queue, NAT gateway,
Glue run or daily schedule. After source/rights gates and implementation approval:

- Fetch the permitted SAP data once per weekly refresh using the documented
  current read-only REST method. Proposed limits:14gas days,at most2response pages,
 2MiB per response,8second HTTP timeout and30second fetch wall-clock deadline.
  Verify supported pagination first; a limit hit produces incomplete availability,
  never a silently truncated series or unrestricted retries.
- Persist raw payload, request/catalogue metadata and exact versions in the
  existing private lake; normalize validated gas prices to a separate private
  artifact, outside the electricity input contract.
- Publish a public-safe gas-price profile in the existing publication action
  only after data and permission gates pass; preserve an immutable run copy.
- Add a compact separate **GB Gas — System Average Price (SAP)** daily/MA chart,
  native p/kWh labels, retrieval/source dates and visible stale/pending states.
  Optional GBP/MWh display is an explicit unit conversion, not a new price series.
- Keep power publication independent: gas API outages must not erase a valid
  power snapshot. Publish an explicit gas-unavailable state with current attempted
  date and preserve dated prior good data for review, not as falsely current.

This avoids patching the existing ingestion Lambda's unrelated local ENTSO-E
repairs and avoids another Spark/AI workload for a small daily price series.
Inspect actual IAM for exact private/public prefixes before deployment; do not
broaden policies speculatively. No new credentials are expected if the documented
public REST access applies to the selected item. Any discovered credential
requirement stops for secure-store/access planning, not hard-coded keys.

Excluded: real-time ticks, exchange trade volumes, TTF/NBP futures curves, rolling
futures contracts, FX series, a new gas-demand model, replacing ENTSOG allocation
with SAP, new AI inference/retraining, sweeping dashboard redesign, vendor signup,
contacting providers, paid feeds, a broad Terraform apply or automatic Git push.

## Cost gates

The ceiling is **the existing GBP5/month total**, including fees/tax, not an extra
GBP5 gas budget. Existing workload actuals are still to be reviewed after the
28 December run. API openness is verified; zero provider charges and this
project's display/derived rights are not yet an established commercial quote.

Planning envelope: at most **GBP0.25/month incremental gas infrastructure**,
provided the combined baseline plus source/licence fees, tax/FX/payment fees and
the increment remains below GBP5. This is a proposed engineering allowance,
**not measured spend or an AWS price quote**. No free-tier assumption.

- Reuse existing Lambda/S3/CloudFront. No new hosted zone, secret, always-on
  service, Glue execution or model inference is planned for gas prices.
- Design for five weekly runs/month: at most one small catalogue-approved history
  request/run plus documented pagination; cache immutable history and use bounded
  source-supported revision overlap. Catalogue verification is a one-time preflight.
- Before deployment, price the actual response sizes, runtime/memory, S3
  requests/storage/logs, public transfer/requests and any source licence using
  current region/service prices and observed baseline. Do not infer whole-account
  spend from the gas route or count the prior evaluation reservations as invoices.
- No subscription trial, external-display agreement or paid product is activated
  under this planning authorization. If consent comes with a charge that cannot
  fit the total ceiling, stop and keep gas-price availability explicitly pending.

## Stages, acceptance gates and next transition

| Stage | Deliverable | Pass / stop condition |
|---|---|---|
| G0 — this plan | Source comparison, typed contract, permission-request draft, cost/validation/rollback gates | Complete as planning; no live changes |
| G1 — source/access proof | Official catalogue and exact current REST request/response, identity/unit/gas-day/revision/lag metadata; bounded sample comparison to source | Stop for inaccessible docs, ambiguous item/units or inadequate history. Do not substitute a third-party scraper. |
| G2 — rights/cost | Provider's applicable permission/licence or written confirmation for this public chart, derived MA and storage; all-in budget assessment | No public publication until resolved. A permission request must be reviewed and sending explicitly authorized. |
| G3 — local implementation | Minimal adapter/schema/UI plus meaningful offline tests and candidate/rollback ZIP | No AWS changes; do not include unrelated dirty files. Use clearly synthetic fixtures until source reuse scope permits representative fixtures. |
| G4 — scoped live readiness | Exact reviewed code/config/permission scope, Linux package check, expected impact and recovery commands | Owner explicitly requests deployment for this gas task before AWS modifications. No broad apply. |
| G5 — bounded publication check | One source retrieval/publication-only verification, no model/Glue call; data values, units, dates, MA and HTTP/UI evidence | Revert scoped change on regression; do not run paid inference or alter the weekly schedule to make the check pass. |
| G6 — first scheduled observation | Source lag/coverage, gas/power independence, actual incremental spend | Mark live verified only on evidence; retain limitation labels. Existing migration close-out remains independently ordered. |

Stage names above are local to this plan; they **do not authorize or advance** the
repository's deferred AI corpus/orchestration P3 milestone.

Minimum tests: exact item/product identity; p/kWh-to-GBP/MWh conversion using
Decimal; negative/zero/NaN/inf handling; gas-day/DST boundaries; observed versus
retrieved timestamps; duplicate and revised releases at a cutoff; seven-day
window arithmetic and missing weekends/days; late publication; source throttling,
timeouts and oversized replies; safe public provenance; source failure preserving
power; chart commodity/unit/source-date and stale/unavailable rendering.

Rollback: retain previous Lambda ZIP/config and index/assets, last good public
gas profile and immutable references; disable only the new gas path and restore
its previous code/UI/profile if needed. Keep current power/Mistral endpoint,
secret, IAM/OAC and weekly schedule intact. No unrelated ingestion/data reset.

Next tracker-ordered work: 28 December migration observation/spend/commit remains
pending. The next **gas** item is G1 source verification and G2 rights/cost proof;
it is a separate scoped follow-up. Planning is complete; gas prices are not live.

## Primary sources checked

- [National Gas REST API and catalogue](https://data.nationalgas.com/apis/rest-apis).
- [National Gas REST authentication FAQ](https://www.nationalgas.com/our-businesses/operational-data/gas-data-portal/soap-rest-api-transition/soap-rest-api-transition).
- [National Gas OCM/SAP definition](https://www.nationalgas.com/our-businesses/day-commodity-market).
- [National Gas April 2026 forum, SAP p/kWh chart](https://www.nationalgas.com/sites/default/files/documents/National%20Gas%20Energy%20Forum%20-%2016%20Apr%202026.pdf), page10.
- [National Gas data reproduction disclaimer](https://data.nationalgas.com/data-disclaimer).
- [EEX gas spot products](https://www.eex.com/en/markets/natural-gas/gas-spot).
- [EEX index descriptions](https://www.eex.com/en/market-data/indices-benchmark/indices).
- [EEX external-use licensing](https://www.eex.com/en/market-data/licensing-policies).
- [EEX current File Cloud migration](https://www.eex.com/en/market-data/eex-group-datasource/end-of-day-prices/file-cloud-migration).
- [ICE natural-gas products](https://www.ice.com/products/Futures-Options/Energy/Natural-Gas).
- [ICE Endex market-data policy](https://status.ice.com/publicdocs/ICE_Endex_Market_Data_Policy.pdf).
