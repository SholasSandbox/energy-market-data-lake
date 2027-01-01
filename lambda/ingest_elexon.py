"""
Lambda ingestion for Elexon Insights Solution (UK electricity).
Writes raw JSON to S3 in partition-friendly paths.
"""
import logging
import math
import os
import urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

import urllib.parse
import urllib.request

S3_BUCKET = os.environ.get("S3_BUCKET")
HTTP_TIMEOUT_SECONDS = int(os.environ.get("HTTP_TIMEOUT_SECONDS", "30"))
# Insights Solution base URL
ELEXON_BASE_URL = os.environ.get(
    "ELEXON_BASE_URL", "https://data.elexon.co.uk/bmrs/api/v1"
)

# Endpoints wired for this project (UK Elexon):
# - Demand by bidding zone (GSP group proxy): /datasets/ATL
# - System prices (includes SBP/SSP): /balancing/settlement/system-prices/{settlementDate}

ATL_ENDPOINT = f"{ELEXON_BASE_URL}/datasets/ATL"
SYSTEM_PRICES_ENDPOINT = f"{ELEXON_BASE_URL}/balancing/settlement/system-prices"

# ENTSO-E (EU electricity) - requires security token
ENTSOE_BASE_URL = os.environ.get("ENTSOE_BASE_URL", "https://web-api.tp.entsoe.eu/api")
ENTSOE_TOKEN = os.environ.get("ENTSOE_TOKEN", "").strip()

# ENTSOG (EU gas) - public API
ENTSOG_BASE_URL = os.environ.get("ENTSOG_BASE_URL", "https://transparency.entsog.eu/api/v1")

# Default EIC codes for requested zones (GB, FR, DE-LU, NL)
ENTSOE_ZONE_MAP = {
    "GB": "10YGB----------A",
    "FR": "10YFR-RTE------C",
    "DE": "10Y1001A1001A82H",  # DE-LU bidding zone
    "NL": "10YNL----------L",
}


def fetch_url(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "energy-market-lake/1.0"})
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
        return resp.read()


def build_query_url(base_url: str, params: dict) -> str:
    return f"{base_url}?{urllib.parse.urlencode(params)}"


def entsoe_query(params: dict) -> bytes:
    if not ENTSOE_TOKEN:
        raise ValueError("ENTSOE_TOKEN is required for ENTSO-E requests")
    params_with_token = {"securityToken": ENTSOE_TOKEN, **params}
    url = build_query_url(ENTSOE_BASE_URL, params_with_token)
    return fetch_url(url)


def entsog_query(endpoint: str, params: dict) -> bytes:
    base = f"{ENTSOG_BASE_URL}/{endpoint}"
    url = build_query_url(base, params)
    return fetch_url(url)


def _warn_entsoe(warnings, message):
    warnings.append(message)
    logging.warning("%s", message)


def _validate_entsoe(payload, field):
    # A successful HTTP response can still be an acknowledgement with no data.
    root = ET.fromstring(payload)
    for period in root.findall(".//{*}TimeSeries/{*}Period"):
        if not (period.findtext("{*}timeInterval/{*}start") and period.findtext("{*}resolution")):
            continue
        for point in period.findall("{*}Point"):
            try:
                if int(point.findtext("{*}position", "")) > 0 and math.isfinite(
                    float(point.findtext("{*}" + field, ""))
                ):
                    return
            except ValueError:
                continue
    raise ValueError("No usable ENTSO-E points")


def _ingest_entsoe(s3, dates, zones, keys, warnings):
    for zone in dict.fromkeys(zones):
        eic = ENTSOE_ZONE_MAP.get(zone)
        if not eic:
            _warn_entsoe(warnings, f"ENTSO-E unsupported zone: {zone}")
            continue
        requests = (
            ("actual_load", "quantity", {
                "documentType": "A65", "processType": "A16", "outBiddingZone_Domain": eic,
            }),
            ("day_ahead_prices", "price.amount", {
                "documentType": "A44", "in_Domain": eic, "out_Domain": eic,
            }),
        )
        for day in dates:
            for dataset, field, params in requests:
                label = f"ENTSO-E {zone} {day} {dataset}"
                try:
                    payload = entsoe_query({
                        **params,
                        "periodStart": day.strftime("%Y%m%d0000"),
                        "periodEnd": (day + timedelta(days=1)).strftime("%Y%m%d0000"),
                    })
                    _validate_entsoe(payload, field)
                    key = f"raw/source=entsoe/dataset={dataset}/zone={zone.lower()}/date={day}/payload.xml"
                    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=payload)
                    keys.append(key)
                except urllib.error.HTTPError as exc:
                    _warn_entsoe(warnings, f"{label}: HTTP {exc.code}")
                    if exc.code in (401, 403, 429):
                        return
                except Exception as exc:
                    # Exception text may contain the token-bearing request URL.
                    _warn_entsoe(warnings, f"{label}: {type(exc).__name__}")


def handler(event, context):
    if not S3_BUCKET:
        raise ValueError("S3_BUCKET is required")

    now = datetime.now(timezone.utc)
    backfill_days = int(os.environ.get("BACKFILL_DAYS", "30"))
    if backfill_days < 1:
        raise ValueError("BACKFILL_DAYS must be >= 1")

    requested_date = None
    if isinstance(event, dict):
        requested_date = event.get("date") or event.get("ingest_date")
    requested_date = requested_date or os.environ.get("INGEST_DATE")
    if requested_date:
        dates = [datetime.strptime(requested_date, "%Y-%m-%d").date()]
    else:
        dates = [(now - timedelta(days=day_offset)).date() for day_offset in range(backfill_days)]

    # Lazy import to keep local testing simple
    import boto3  # noqa: WPS433

    s3 = boto3.client("s3")
    s3_keys = []
    warnings = []
    # Backfill window (default 30 days) for UK demand by bidding zone + system prices.
    for day in dates:
        date_str = day.strftime("%Y-%m-%d")
        start = f"{date_str}T00:00:00.000Z"
        end = f"{date_str}T23:59:59.000Z"

        # Demand by bidding zone (GSP group proxy)
        atl_url = (
            f"{ATL_ENDPOINT}?format=json&PublishDateTimeFrom={start}"
            f"&PublishDateTimeTo={end}"
        )

        # System prices (includes SBP/SSP imbalance prices)
        sys_prices_url = f"{SYSTEM_PRICES_ENDPOINT}/{date_str}"

        try:
            atl_payload = fetch_url(atl_url)
            sys_prices_payload = fetch_url(sys_prices_url)

            atl_key = f"raw/source=elexon/dataset=atl/date={date_str}/payload.json"
            sys_key = f"raw/source=elexon/dataset=system_prices/date={date_str}/payload.json"

            s3.put_object(Bucket=S3_BUCKET, Key=atl_key, Body=atl_payload)
            s3.put_object(Bucket=S3_BUCKET, Key=sys_key, Body=sys_prices_payload)
            s3_keys.extend([atl_key, sys_key])
        except Exception as exc:
            warnings.append(
                f"Elexon ingestion failed for {date_str}: {type(exc).__name__}: {exc}"
            )

    # ENTSO-E ingestion (EU electricity) - actual load + day-ahead prices
    entsoe_zones = os.environ.get("ENTSOE_ZONES", "GB,FR,DE,NL").split(",")
    entsoe_zones = [z.strip().upper() for z in entsoe_zones if z.strip()]
    if entsoe_zones and not ENTSOE_TOKEN:
        _warn_entsoe(warnings, "ENTSO-E skipped: ENTSOE_TOKEN is missing or blank")
    elif entsoe_zones:
        _ingest_entsoe(s3, dates, entsoe_zones, s3_keys, warnings)

    # ENTSOG ingestion (EU gas) - flows + demand proxies
    entsog_point_dirs = os.environ.get("ENTSOG_POINT_DIRECTIONS", "")
    entsog_point_dirs = [p.strip() for p in entsog_point_dirs.split(",") if p.strip()]
    entsog_flow_indicator = os.environ.get("ENTSOG_FLOW_INDICATOR", "Physical Flow")
    entsog_demand_indicator = os.environ.get("ENTSOG_DEMAND_INDICATOR", "Allocation")
    entsog_period_type = os.environ.get("ENTSOG_PERIOD_TYPE", "day")
    entsog_timezone = os.environ.get("ENTSOG_TIMEZONE", "WET")
    entsog_limit = os.environ.get("ENTSOG_LIMIT", "1000")
    entsog_include_exemptions = os.environ.get("ENTSOG_INCLUDE_EXEMPTIONS", "0")

    if entsog_point_dirs:
        for day in dates:
            date_str = day.strftime("%Y-%m-%d")

            for pd in entsog_point_dirs:
                # Flows (operational datas)
                try:
                    flow_payload = entsog_query(
                        "operationaldatas",
                        {
                            "pointDirection": pd,
                            "from": date_str,
                            "to": date_str,
                            "indicator": entsog_flow_indicator,
                            "periodType": entsog_period_type,
                            "timeZone": entsog_timezone,
                            "limit": entsog_limit,
                            "includeExemptions": entsog_include_exemptions,
                        },
                    )
                    flow_key = (
                        "raw/source=entsog/dataset=gas_flow/"
                        f"point_direction={urllib.parse.quote(pd, safe='')}/"
                        f"date={date_str}/payload.json"
                    )
                    s3.put_object(Bucket=S3_BUCKET, Key=flow_key, Body=flow_payload)
                    s3_keys.append(flow_key)
                except Exception as exc:
                    warnings.append(
                        "ENTSOG gas_flow ingestion failed for "
                        f"{pd} {date_str}: {type(exc).__name__}: {exc}"
                    )

                # Demand proxy from operational allocations at the same point direction.
                try:
                    demand_payload = entsog_query(
                        "operationaldatas",
                        {
                            "pointDirection": pd,
                            "from": date_str,
                            "to": date_str,
                            "indicator": entsog_demand_indicator,
                            "periodType": entsog_period_type,
                            "timeZone": entsog_timezone,
                            "limit": entsog_limit,
                            "includeExemptions": entsog_include_exemptions,
                        },
                    )
                    demand_key = (
                        "raw/source=entsog/dataset=gas_demand/"
                        f"point_direction={urllib.parse.quote(pd, safe='')}/"
                        f"date={date_str}/payload.json"
                    )
                    s3.put_object(Bucket=S3_BUCKET, Key=demand_key, Body=demand_payload)
                    s3_keys.append(demand_key)
                except Exception as exc:
                    warnings.append(
                        "ENTSOG gas_demand ingestion failed for "
                        f"{pd} {date_str}: {type(exc).__name__}: {exc}"
                    )

    if not s3_keys:
        warning_text = "; ".join(warnings) if warnings else "no warnings captured"
        raise RuntimeError(f"No datasets were ingested successfully: {warning_text}")

    return {
        "status": "ok" if not warnings else "partial",
        "s3_keys": s3_keys,
        "warnings": warnings,
    }


def lambda_handler(event, context):
    return handler(event, context)
