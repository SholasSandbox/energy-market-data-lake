"""Fixed seed legacy extract and synthetic market fixtures, version 1."""

import csv
from dataclasses import replace
from pathlib import Path

from .trades import PHYSICAL, Event, power
from .value import markets

MWH_PER_THERM = 0.0293071


def normalize(therms, pence):
    return therms * MWH_PER_THERM, pence / (100 * MWH_PER_THERM)


def portfolio(scale=1):
    if not 0 < scale <= 100:
        raise ValueError("volume scale")
    result = power()
    with Path(__file__).with_name("legacy.csv").open(newline="") as source:
        for row in csv.DictReader(source):
            quantity = tuple(
                float(row.pop(k)) for k in ("winter_1", "winter_2", "summer")
            )
            result.append(
                Event(
                    quantity=quantity,
                    strike=float(row.pop("strike")),
                    side=int(row.pop("side")),
                    **row,
                )
            )
    return [replace(e, quantity=tuple(scale * q for q in e.quantity)) for e in result]


def curves():
    a, b = markets()
    return (
        replace(
            a,
            prices={
                **a.prices,
                "DE": (55, 60, 65),
                "NBP": (28, 31, 26),
                "TTF": (32, 34, 29),
            },
            basis=dict.fromkeys(["GB", "DE", "NBP", "TTF"], 0),
        ),
        replace(
            b,
            prices={
                **b.prices,
                "DE": (57, 65, 68),
                "NBP": (29, 34, 27),
                "TTF": (33, 36, 30),
            },
            basis={"GB": 0, "DE": 0, "NBP": 1, "TTF": 0},
            profiles={**b.profiles, "G": (100, 90, 30)},
        ),
    )


def positions(rows):
    groups = {}
    for r in rows:
        for block in r["blocks"]:
            if block["settled"]:
                continue
            key = r["hub"], block["day"]
            p = groups.setdefault(
                key,
                {
                    "commodity": r["commodity"],
                    "hub": r["hub"],
                    "day": block["day"],
                    "supply": 0,
                    "demand": 0,
                    "hedge": 0,
                    "exposure": 0,
                },
            )
            q = block["mwh"]
            if r["product"] in PHYSICAL:
                p["supply"] += q
                if r["product"] == "indexed":
                    p["exposure"] -= q
                else:
                    p["exposure"] += q
            else:
                p["hedge"] += q * r["side"]
    for p in groups.values():
        # Supply-sized gas demand. Power includes open load beyond fixed procurement.
        p["demand"] = p["supply"] + (3 if p["hub"] == "DE" else 0)
        if p["hub"] == "DE":
            p["exposure"] = -3
        p["net"] = p["exposure"] + p["hedge"]
        p["cover"] = -p["hedge"] / p["exposure"] if p["exposure"] else None
    return list(groups.values())
