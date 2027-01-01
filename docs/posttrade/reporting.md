# Simulated reporting contracts

Reviewed 1 January 2027. The UK utility has off-facility, uncleared
bilateral swaps. Scenario data assigns the US dealer or EU financial
counterparty as the reporting party for its side. No dual jurisdiction,
clearing, delegation, exemptions or actual party classification is inferred.
Physical contracts assume genuine delivery outside the sample derivatives
obligations. Unknown derivative scenarios stop the run. SIM identifiers are
deliberately invalid for external use.

## US sample

The [CFTC register](https://www.cftc.gov/LawRegulation/DoddFrankAct/Rulemakings/DF_17_Recordkeeping/index.htm)
lists the [December 2023 specification, version 3.3](https://www.cftc.gov/media/9921/Part43_45TechnicalSpecification12132023CLEAN/download).
The [public transaction definition](https://www.ecfr.gov/current/title-17/chapter-I/part-43/section-43.2)
and [Part 43 timing](https://www.ecfr.gov/current/title-17/chapter-I/part-43/section-43.3)
inform the immediate ASATP queue label. Assume H and N are arm's-length
price-forming swaps. H changes one scheduled quantity at the same strike
with no repricing by assumption. Part 43 covers the two new trades in this
fixture. Reassess any negotiated repricing separately.

[Creation](https://www.ecfr.gov/current/title-17/chapter-I/part-45/section-45.3)
and [continuation](https://www.ecfr.gov/current/title-17/chapter-I/part-45/section-45.4)
use the dealer scenario. Creation and lifecycle data are due by end of next
business day. Valuation is daily on business days. H has Part 45 NEWT,
MODI and VALU. N has NEWT and VALU. CO is the commodity asset class.
Field 55 refers to the [ISO external code set](https://www.iso20022.org/catalogue-messages/additional-content-messages/external-code-sets).
The December 2026 download contains 3Q2026_externalcodesets_v1.json,
with MWHO for total energy in MWh. The code is separate from a delivery rate.

## EU sample

[Article 9](https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=CELEX:02012R0648-20250117)
provides the next-working-day event rule. [Implementing Regulation 2022/1860](https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=CELEX:32022R1860)
applies from 29 April 2024. See Article 3 and Annex Table 2 including
fields 119–129 and 151–152. The simulated EU FC reports V and T, each
with NEWT and an outstanding-contract daily VALU. Use reporter perspective
by reversing the utility MtM. The synthetic valuation cut stands in for an
end-of-day result. No holiday or deadline engine runs here.

Checked the [ESMA reporting register](https://www.esma.europa.eu/data-reporting/emir-reporting),
[6 September 2023 validation workbook](https://www.esma.europa.eu/sites/default/files/library/esma74-362-2683_emir_refit_validation_rules_reconciliation_tolerances_and_template_for_notifications_of_dq_issues.xlsx)
and [27 November 2023 incoming schema package](https://www.esma.europa.eu/sites/default/files/emir_refit_-_incoming_messages_-_final_-_v1.0.0.zip).
The archive contains auth.030.001.03_ESMAUG_DATTAR_1.1.0.xsd.
Verified energy enumeration values in the XSD and unit and gas hub lists
in the workbook. V uses NRGY/ELEC/OTHR, shaped SHPD and MWAT, twice the
half-hour MWh. T uses NRGY/NGAS/TTFG, GASD and MWHD for daily quantities.
NBPG is the NBP alternative. No gas capture metric is used.

## Limits and audit

reports.py maps source and version to obligation identity, trade to synthetic
UTI, hub/product to placeholder UPI, party to placeholder LEI, side to
reporter direction and block quantities to delivery terms. NEWT/TRAD represents
creation. A rejected NEWT is retried with the missing identifier restored.
It never changes the economic version. ACKs are local journal entries.
Expected accepted content and ordered actions are checked separately.

The output is internal JSON. The checks cover a subset of fields, with no
full XML generation, SDR-specific transport validation, product identifier
lookup, legal opinion or certification. The CFTC release-specific compliance
dates and any subsequent commodity-specific relief were not independently
established. No assertion is made about universal reportability or mandatory
regulatory conversions. Use the source versions above only for this fixture.
