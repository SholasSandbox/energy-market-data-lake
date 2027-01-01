"""Three representative delivery blocks. Buyer economics, unrounded until display."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from math import fsum, isfinite

from .trades import CLOSE, DATES, OPEN, PHYSICAL, interval


@dataclass(frozen=True)
class Market:
    id: str
    at: datetime
    prices: dict
    basis: dict
    eur_gbp: float
    rate: float
    profiles: dict


def markets():
    a = Market("synthetic-A", OPEN, {"GB": (60, 70, 80)}, {"GB": 0}, 0.8, 0, {})
    b = Market(
        "synthetic-B", CLOSE, {"GB": (62, 75, 82)}, {"GB": 0}, 0.85, 0, {"S": (2, 4, 6)}
    )
    return a, b


def check(m, asof, trades):
    if not m.id or not timedelta(0) <= asof - m.at < timedelta(days=1):
        raise ValueError("missing, stale or future snapshot")
    if (
        not isfinite(m.eur_gbp)
        or m.eur_gbp <= 0
        or not isfinite(m.rate)
        or m.rate <= -1
    ):
        raise ValueError("FX or rate")
    for e in trades.values():
        prices = m.prices.get(e.hub, ())
        if (
            len(prices) != len(DATES)
            or not all(isfinite(p) for p in prices)
            or not isfinite(m.basis.get(e.hub, float("nan")))
        ):
            raise ValueError("incomplete curve")
        if e.trade in m.profiles:
            q = m.profiles[e.trade]
            if (
                e.product not in ("solar", "wind", "indexed", "virtual")
                or len(q) != len(DATES)
                or not all(isfinite(v) and v >= 0 for v in q)
            ):
                raise ValueError("profile")


def fx(currency, target, m):
    rates = {"EUR": m.eur_gbp, "GBP": 1}
    return rates[currency] / rates[target]


def contract(e, m, asof):
    # Scalar port of gb-solar-ppa-demo/ppa_mc.py value_contract and time_grid.
    pv = cash = cost = replacement = volume = 0.0
    prices = []
    blocks = []
    for day, energy, price in zip(
        DATES, m.profiles.get(e.trade, e.quantity), m.prices[e.hub]
    ):
        price += m.basis[e.hub]
        start, end = interval(e.hub, day)
        fixed = price + e.strike if e.product == "indexed" else e.strike
        settlement = e.side * energy * (price - fixed)
        settled = end <= asof
        if settled:
            cash += settlement
        else:
            df = (1 + m.rate) ** (-(end - asof).total_seconds() / (365 * 86400))
            pv += settlement * df
            volume += energy
            prices.append(price)
            replacement += energy * price
            if e.product in PHYSICAL:
                cost += energy * fixed
        blocks.append(
            {
                "day": day,
                "start": start,
                "end": end,
                "mwh": energy,
                "price": price,
                "spread_value": settlement,
                "settled": settled,
            }
        )
    capture = (
        replacement / volume
        if volume and e.product in ("solar", "wind", "virtual")
        else None
    )
    base = fsum(prices) / len(prices) if prices else 0
    return {
        "pv": pv,
        "cash": cash,
        "cost": cost,
        "replacement": replacement if e.product in PHYSICAL else None,
        "volume": volume,
        "capture": capture,
        "capture_rate": capture / base if capture is not None and base > 0 else None,
        "blocks": blocks,
    }


def bridge(old, new, a, b, target="GBP"):
    if a.id == b.id:
        raise ValueError("reused market identity")
    check(a, OPEN, old)
    check(b, CLOSE, new)
    rows = []
    for trade in sorted(old.keys() | new.keys()):
        before, after = old.get(trade), new.get(trade)
        e = after or before
        if (
            before
            and not after
            and any(end <= CLOSE for _, end in (interval(e.hub, d) for d in DATES))
        ):
            raise ValueError("closed trade requires explicit settlement history")
        if before and after and before != after:
            for i, day in enumerate(DATES):
                if interval(e.hub, day)[1] <= after.effective and (
                    before.quantity[i] != after.quantity[i]
                    or before.strike != after.strike
                ):
                    raise ValueError("restatement requires settlement history")
        opening = contract(before, a, OPEN)["pv"] if before else 0.0
        closing = (
            contract(after, b, CLOSE) if after else {"pv": 0, "cash": 0, "blocks": []}
        )
        r0, r1 = fx(e.currency, target, a), fx(e.currency, target, b)
        last = opening * r0
        explain = {}
        m = a
        for factor, changes in [
            ("curve", {"prices": b.prices}),
            ("basis", {"basis": b.basis}),
            (
                "generation" if e.commodity == "power" else "gas demand",
                {"profiles": b.profiles},
            ),
            ("discount and time", {"rate": b.rate}),
            ("FX", {"eur_gbp": b.eur_gbp}),
            ("lifecycle", {}),
        ]:
            m = replace(m, **changes)
            leg = after if factor == "lifecycle" else before
            when = CLOSE if factor in ("discount and time", "FX", "lifecycle") else OPEN
            v = contract(leg, m, when) if leg else {"pv": 0, "cash": 0}
            current = (v["pv"] + v["cash"]) * fx(e.currency, target, m)
            explain[factor] = current - last
            last = current
        realised = closing["cash"] * r1
        unrealised = closing["pv"] * r1 - opening * r0
        pnl = realised + unrealised
        explain["residual"] = pnl - fsum(explain.values())
        if abs(explain["residual"]) > 0.005 or not all(
            map(isfinite, [pnl, *explain.values()])
        ):
            raise ValueError("unreconciled")
        rows.append(
            dict(
                **e.row(),
                **closing,
                opening=opening,
                opening_reporting=opening * r0,
                closing_reporting=closing["pv"] * r1,
                realised=realised,
                unrealised=unrealised,
                pnl=pnl,
                explain=explain,
            )
        )
    return rows
