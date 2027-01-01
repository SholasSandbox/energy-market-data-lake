"""Immutable full-state legacy events, effective time and knowledge time."""

from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from math import isfinite
from zoneinfo import ZoneInfo

OPEN = datetime(2027, 1, 5, 5, tzinfo=UTC)
CLOSE = OPEN + timedelta(days=1)
DATES = ("2027-01-05", "2027-01-12", "2027-07-12")
HUBS = {
    "GB": ("power", "GBP"),
    "DE": ("power", "EUR"),
    "NBP": ("gas", "GBP"),
    "TTF": ("gas", "EUR"),
}
PHYSICAL = {"solar", "wind", "baseload", "fixed", "indexed"}
CLOSED = {"cancel", "terminate", "mature", "roll-out"}


def interval(hub, day):
    zone = ZoneInfo(
        {
            "GB": "Europe/London",
            "DE": "Europe/Berlin",
            "NBP": "Europe/London",
            "TTF": "Europe/Amsterdam",
        }[hub]
    )
    hour = {"NBP": 5, "TTF": 6}.get(hub, 12)
    start = datetime.fromisoformat(day).replace(hour=hour, tzinfo=zone)
    length = timedelta(days=1) if hub in ("NBP", "TTF") else timedelta(minutes=30)
    return start.astimezone(UTC), (start + length).astimezone(UTC)


@dataclass(frozen=True)
class Event:
    trade: str
    product: str
    hub: str
    currency: str
    commodity: str
    quantity: tuple[float, ...]
    strike: float
    party: str
    link: str = ""
    side: int = 1
    version: int = 1
    action: str = "new"
    executed: datetime = OPEN - timedelta(hours=18)
    effective: datetime = OPEN - timedelta(hours=18)
    recorded: datetime = OPEN - timedelta(hours=17)
    source: str = ""
    unit: str = "MWh"

    @property
    def key(self):
        return self.source or f"{self.trade}-{self.version}"

    def row(self):
        return dict(
            asdict(self),
            source=self.key,
            agreement="AGR-" + self.trade,
            entity="SIM-UK",
            book=self.commodity + "-procurement",
            quote=self.currency + "/MWh",
            delivery=DATES,
            frequency="interval end",
        )


def validate(e, previous):
    if (
        not e.trade
        or not e.party
        or HUBS.get(e.hub) != (e.commodity, e.currency)
        or e.unit != "MWh"
    ):
        raise ValueError("identity, currency or units")
    allowed = (
        {"solar", "wind", "baseload", "virtual", "swap"}
        if e.commodity == "power"
        else {"fixed", "indexed", "swap"}
    )
    if (
        e.product not in allowed
        or e.side not in (1, -1)
        or (e.product != "swap" and e.side != 1)
    ):
        raise ValueError("instrument")
    if (
        len(e.quantity) != len(DATES)
        or not all(isfinite(q) and q >= 0 for q in e.quantity)
        or not isfinite(e.strike)
    ):
        raise ValueError("terms")
    if (
        any(t.utcoffset() is None for t in (e.executed, e.effective, e.recorded))
        or e.recorded < e.executed
    ):
        raise ValueError("time")
    if not previous:
        if e.version != 1 or e.action != "new":
            raise ValueError("missing predecessor")
        return
    if (
        previous.action in CLOSED
        or e.version != previous.version + 1
        or e.effective < previous.effective
    ):
        raise ValueError("version conflict")
    if any(
        getattr(e, k) != getattr(previous, k)
        for k in ("product", "hub", "currency", "party", "link", "side")
    ):
        raise ValueError("identity change")
    if e.action not in CLOSED | {"amend", "correct", "partial"}:
        raise ValueError("action")
    if e.action == "partial" and (
        not 0 < sum(e.quantity) < sum(previous.quantity)
        or any(a > b for a, b in zip(e.quantity, previous.quantity))
    ):
        raise ValueError("partial termination")


def replay(events, asof, known=None):
    seen, rejected, history, state = {}, [], [], {}
    valid = []
    for e in events:
        if any(t.utcoffset() is None for t in (e.executed, e.effective, e.recorded)):
            rejected.append((e.key, "time"))
        else:
            valid.append(e)
    for e in sorted(valid, key=lambda x: (x.trade, x.version, x.recorded, x.key)):
        if e.recorded > (known or asof) or e.effective > asof:
            continue
        if e.key in seen:
            if seen[e.key] != e:
                rejected.append((e.key, "source conflict"))
            continue
        seen[e.key] = e
        try:
            validate(e, state.get(e.trade))
        except ValueError as error:
            rejected.append((e.key, str(error)))
            continue
        state[e.trade] = e
        history.append(e)
    active = {k: v for k, v in state.items() if v.action not in CLOSED}
    for e in list(active.values()):
        if e.product == "swap" and (
            e.link not in active
            or active[e.link].hub != e.hub
            or active[e.link].product not in PHYSICAL
        ):
            rejected.append((e.key, "unmatched hedge"))
            del active[e.trade]
    return active, history, rejected


def power():
    solar = Event("S", "solar", "GB", "GBP", "power", (2, 4, 5), 65, "SIM-GENERATOR")
    hedge = Event(
        "H", "swap", "GB", "GBP", "power", (1, 2, 3), 70, "SIM-US-SD", "S", -1
    )
    change = OPEN + timedelta(hours=3)
    return [
        solar,
        hedge,
        replace(
            hedge,
            version=2,
            action="amend",
            quantity=(1, 3, 3),
            executed=change,
            effective=change,
            recorded=change + timedelta(minutes=1),
        ),
        solar,
    ]
