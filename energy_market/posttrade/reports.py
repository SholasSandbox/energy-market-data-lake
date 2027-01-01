"""Assessed fixture scenarios only. No network or wire-format claims."""

import json
from math import isfinite

from .trades import CLOSE, DATES, PHYSICAL

VERSIONS = {"43": "CFTC-3.3", "45": "CFTC-3.3", "EU": "EMIR-2022-1860"}
ACTIONS = {
    "new": "NEWT",
    "amend": "MODI",
    "partial": "MODI",
    "correct": "CORR",
    "terminate": "TERM",
    "roll-out": "TERM",
}


def assessment(e):
    if e.product in PHYSICAL:
        return "excluded: physical delivery"
    if e.action not in ACTIONS:
        return "unknown"
    return {"SIM-US-SD": "US", "SIM-EU-FC": "EU"}.get(e.party, "unknown")


def emir(e):
    gas = e.commodity == "gas"
    return {
        "group": "NRGY",
        "base": "NGAS" if gas else "ELEC",
        "detail": {"NBP": "NBPG", "TTF": "TTFG"}.get(e.hub, "OTHR"),
        "load": "GASD" if gas else "SHPD",
        "rate_unit": "MWHD" if gas else "MWAT",
        "rate": [q if gas else 2 * q for q in e.quantity],
    }


def cftc(e, regime):
    return {
        "asset": "CO",
        "purpose": "dissemination" if regime == "43" else "regulatory",
        "underlying": e.commodity,
        "wire_unit": "MWHO",
    }


def message(e, regime, pv=None):
    valuation = pv is not None
    action = "VALU" if valuation else ACTIONS[e.action]
    stamp = CLOSE if valuation else e.executed
    key = f"{regime}/{e.key}/{action}/{stamp.date()}"
    payload = dict(
        id=key,
        regime=regime,
        spec=VERSIONS[regime],
        simulation=True,
        trade=e.trade,
        version=e.version,
        reporting_lei="SIM-LEI-" + e.party,
        other_lei="SIM-LEI-UK",
        uti="SIM-UTI-" + e.trade,
        upi="SIM-" + e.hub + "-" + e.product,
        reporter=e.party,
        other="SIM-UK",
        event_type=None
        if valuation or action == "CORR"
        else ("ETRM" if action == "TERM" else "TRAD"),
        executed=e.executed.isoformat(),
        effective=e.effective.isoformat(),
        action=action,
        asof=stamp.isoformat(),
        currency=e.currency,
        strike=e.strike,
        hub=e.hub,
        periods=list(DATES),
        mwh=list(e.quantity),
        reporter_side=-e.side,
        timing="ASATP"
        if regime == "43"
        else ("daily" if valuation else "next business day"),
        **(emir(e) if regime == "EU" else cftc(e, regime)),
    )
    if valuation:
        payload["mtm"] = -pv  # counterparty view
    return payload


def events(history):
    reports = []
    for e in history:
        scenario = assessment(e)
        if scenario == "US":
            if e.action == "new":
                reports.append(message(e, "43"))
            reports.append(message(e, "45"))
        elif scenario == "EU":
            reports.append(message(e, "EU"))
    return reports


def valuations(active, rows):
    if not rows:
        return []
    by_id = {r["trade"]: r for r in rows}
    if len(by_id) != len(rows) or by_id.keys() != active.keys():
        raise ValueError("partial run")
    result = []
    for k, e in active.items():
        r = by_id[k]
        if r["version"] != e.version or not isfinite(r["pv"]):
            raise ValueError("invalid valuation")
        scope = assessment(e)
        if scope in ("US", "EU"):
            result.append(message(e, "45" if scope == "US" else "EU", r["pv"]))
    return result


def rejection(p):
    """Validate the supported demo contract before comparing to the source."""
    if not p.get("uti"):
        return "missing UTI"
    regime = p.get("regime")
    if regime not in VERSIONS or p.get("spec") != VERSIONS[regime]:
        return "unknown specification"
    if p.get("currency") not in ("GBP", "EUR") or p.get("simulation") is not True:
        return "invalid scope"
    if p.get("action") not in set(ACTIONS.values()) | {"VALU"}:
        return "invalid action"
    if p["action"] == "VALU" and (
        regime == "43"
        or not isinstance(p.get("mtm"), (int, float))
        or not isfinite(p["mtm"])
    ):
        return "invalid valuation"
    if regime == "EU":
        expected = {
            "TTF": ("NGAS", "TTFG", "MWHD", "GASD"),
            "NBP": ("NGAS", "NBPG", "MWHD", "GASD"),
            "GB": ("ELEC", "OTHR", "MWAT", "SHPD"),
            "DE": ("ELEC", "OTHR", "MWAT", "SHPD"),
        }
        if p.get("group") != "NRGY" or tuple(
            p.get(k) for k in ("base", "detail", "rate_unit", "load")
        ) != expected.get(p.get("hub")):
            return "invalid energy mapping"
    elif p.get("wire_unit") != "MWHO" or p.get("asset") != "CO":
        return "invalid commodity unit"
    return None


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, default=str, allow_nan=False) + "\n")
    tmp.replace(path)


class Repository:
    """Single writer. Each recorded local decision survives a restart."""

    def __init__(self, path):
        self.path = path
        self.log = json.loads(path.read_text()) if path.exists() else []

    def accepted(self):
        return {
            a["payload"]["id"]: a["payload"]
            for a in self.log
            if a["status"] == "accepted"
        }

    def acknowledge(self, attempt):
        key = attempt["payload"]["id"]
        previous = [a for a in self.log if a["payload"]["id"] == key]
        if attempt in previous:
            return
        if attempt["attempt"] != len(previous) + 1 or key in self.accepted():
            raise ValueError("unexpected acknowledgement")
        if attempt["status"] == "accepted" and rejection(attempt["payload"]):
            raise ValueError("invalid acknowledgement")
        save(self.path, self.log + [attempt])
        self.log.append(attempt)

    def submit(self, payload, expected):
        key = expected["id"]
        if self.accepted().get(key) == payload:
            return
        reason = rejection(payload)
        if not reason and payload != expected:
            reason = "content mismatch"
        if payload.get("id") != key:
            raise ValueError("unexpected obligation")
        attempts = [a for a in self.log if a["payload"]["id"] == key]
        if len(attempts) >= 3:
            raise ValueError("attempt limit")
        attempt = {
            "payload": payload.copy(),
            "attempt": len(attempts) + 1,
            "stages": ["generated", "validated locally", "submitted to simulator"]
            if not reason
            else ["generated", "submitted to simulator"],
            "status": "rejected" if reason else "accepted",
            "reason": reason,
        }
        self.acknowledge(attempt)

    def differences(self, expected):
        accepted = self.accepted()
        wanted = {p["id"]: p for p in expected}
        if len(wanted) != len(expected):
            raise ValueError("duplicate obligation")
        return sorted(
            k
            for k in accepted.keys() | wanted.keys()
            if accepted.get(k) != wanted.get(k)
        )
