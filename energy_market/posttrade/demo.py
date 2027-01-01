"""Offline, single writer. Publish a manifest only after reconciliation."""

import argparse
import json
from dataclasses import asdict
from datetime import datetime
from hashlib import sha256
from math import fsum
from pathlib import Path

from .portfolio import curves, portfolio, positions
from .reports import Repository, assessment, events, save, valuations
from .trades import CLOSE, OPEN, Event, replay
from .value import bridge, contract


def capture(path, entries):
    if not path.exists():
        save(path, entries)
    elif json.loads(path.read_text()) != json.loads(json.dumps(entries, default=str)):
        raise ValueError("immutable input changed, choose a new run directory")
    return json.loads(path.read_text())


def read_event(record):
    fields = {k: record[k] for k in Event.__dataclass_fields__}
    for k in ("executed", "recorded", "effective"):
        fields[k] = datetime.fromisoformat(fields[k])
    fields["quantity"] = tuple(fields["quantity"])
    return Event(**fields)


def parity(rows, reports=None):
    legacy = json.loads(Path(__file__).with_name("legacy.json").read_text())
    diffs = []
    actions = {}
    for r in reports or []:
        actions.setdefault(r["trade"], []).append(
            f"{r['regime']}/{r['action']}/{r['version']}"
        )
    if reports is not None and actions != legacy["actions"]:
        diffs.append("obligations")
    ref = legacy["reference"]
    if set(ref) != {r["trade"] for r in rows} or len(rows) != len(ref):
        diffs.append("inventory")
    for r in rows:
        actual = [r[k] for k in ("opening", "pv", "cash", "pnl")]
        if any(abs(x - y) > 0.005 for x, y in zip(actual, ref.get(r["trade"], []))):
            diffs.append(r["trade"])
    return diffs


def totals(rows):
    factors = {}
    for r in rows:
        for name, value in r["explain"].items():
            factors[name] = factors.get(name, 0) + value
    return dict(
        explain=factors,
        **{
            k: fsum(r[k] for r in rows)
            for k in (
                "opening_reporting",
                "closing_reporting",
                "realised",
                "unrealised",
                "pnl",
            )
        },
    )


def run(root, markets=None, interrupt=False, extract=None):
    root.mkdir(parents=True, exist_ok=True)
    status = root / "manifest.json"
    # A failed replay cannot demote a previously reconciled snapshot.
    if not status.exists():
        save(status, {"status": "incomplete", "asof": CLOSE})
    raw = capture(
        root / "raw.json",
        [e.row() for e in (portfolio() if extract is None else extract)],
    )
    trades = [read_event(r) for r in raw]
    old, _, issues = replay(trades, OPEN)
    new, history, bad = replay(trades, CLOSE)
    exceptions = (
        issues
        + bad
        + [(e.key, "unassessed") for e in history if assessment(e) == "unknown"]
    )
    save(root / "quarantine.json", exceptions)
    if exceptions:
        raise ValueError("quarantined")
    obligations = events(history)
    save(root / "transactions.json", obligations)
    repo = Repository(root / "attempts.json")
    for p in obligations:
        if not repo.log:
            repo.submit(dict(p, uti=""), p)
            if interrupt:
                raise InterruptedError("restart after rejection")
        repo.submit(p, p)
    # Event delivery is durable even if a price is missing.
    a, b = markets or curves()
    rows = bridge(old, new, a, b)
    differences = parity(rows)
    if differences:
        save(root / "exceptions.json", differences)
        raise ValueError("financial comparison failed")
    capture(root / "market.json", [asdict(a), asdict(b)])
    updates = valuations(new, rows)
    save(root / "valuations.json", updates)
    for p in updates:
        repo.submit(p, p)
    obligations += updates
    differences = repo.differences(obligations) + parity(rows, obligations)
    save(root / "exceptions.json", differences)
    if differences:
        raise ValueError("reconciliation failed")
    model = "blocks-v1"
    run_id = sha256(
        (root / "raw.json").read_bytes()
        + (root / "market.json").read_bytes()
        + model.encode()
    ).hexdigest()[:16]
    for m, at, state in [(a, OPEN, old), (b, CLOSE, new)]:
        save(
            root / ("snapshot-" + at.date().isoformat() + ".json"),
            {
                "run": run_id,
                "model": model,
                "asof": at,
                "market": m.id,
                "trades": [
                    dict(**e.row(), **contract(e, m, at)) for e in state.values()
                ],
            },
        )
    data = {
        "run": run_id,
        "model": model,
        "asof": CLOSE,
        "markets": [a.id, b.id],
        "currency": "GBP",
        "synthetic": True,
        "rows": rows,
        "positions": positions(rows),
        "history": [dict(**e.row(), scope=assessment(e)) for e in history],
        "reports": repo.log,
        "accepted": len(repo.accepted()),
        "exceptions": differences,
        "totals": {
            book: totals([r for r in rows if book in ("all", r["commodity"])])
            for book in ("all", "power", "gas")
        },
    }
    save(root / "curated.json", data)
    save(
        status,
        {
            "status": "complete",
            "asof": CLOSE,
            "run": run_id,
            "dataset": "curated.json",
            "count": len(rows),
        },
    )
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--interrupt", action="store_true")
    args = parser.parse_args()
    print(run(args.directory, interrupt=args.interrupt)["totals"])
