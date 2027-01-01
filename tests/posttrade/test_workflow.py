import json
from dataclasses import replace
from datetime import timedelta

import pytest

from energy_market.posttrade.demo import parity, run
from energy_market.posttrade.portfolio import curves, normalize, portfolio, positions
from energy_market.posttrade.reports import Repository, assessment, events, valuations
from energy_market.posttrade.trades import CLOSE, OPEN, interval, power, replay
from energy_market.posttrade.value import bridge, contract, markets


def test_import():
    events = power()
    old, history, bad = replay(events, OPEN)
    assert len(history) == 2 and not bad and old["H"].quantity == (1, 2, 3)
    new, history, bad = replay(reversed(events), CLOSE)
    assert len(history) == 3 and not bad and new["H"].version == 2
    assert replay(events, CLOSE, OPEN)[0] == old
    assert replay(events[2:3], CLOSE)[2]
    for change in [
        {"currency": "USD"},
        {"unit": "MW"},
        {"quantity": (-1, 0, 0)},
        {"strike": float("nan")},
    ]:
        assert replay([replace(events[0], **change)], OPEN)[2]
    assert replay(events + [replace(events[0], strike=66)], CLOSE)[2]
    assert replay(events + [replace(events[0], source="other")], CLOSE)[2]


@pytest.mark.parametrize(
    "action", ["cancel", "terminate", "mature", "roll-out", "partial", "correct"]
)
def test_lifecycle(action):
    e = power()[0]
    change = replace(e, version=2, action=action, quantity=(1, 1, 1))
    state, _, bad = replay([change, e], CLOSE)
    assert not bad and bool(state) == (action in ("partial", "correct"))


def states(events):
    return replay(events, OPEN)[0], replay(events, CLOSE)[0]


def test_power_golden():
    rows = bridge(*states(power()), *markets())
    h, s = rows
    # S opening -10+20+75, closing 40+102, settlement -6
    assert (s["opening"], s["pv"], s["cash"], s["pnl"]) == (85, 142, -6, 51)
    assert s["cost"] == 650 and s["replacement"] == 792 and s["capture"] == 79.2
    # H opening +10+0-30, closing -15-36, settlement +8
    assert (h["opening"], h["pv"], h["cash"], h["pnl"]) == (-20, -51, 8, -23)
    assert h["explain"]["lifecycle"] == -5 and s["explain"]["generation"] == 17
    assert sum(r["pnl"] for r in rows) == 28
    for r in rows:
        assert sum(r["explain"].values()) == r["pnl"]


def test_virtual():
    a, _ = markets()
    e = replace(power()[0], product="virtual", quantity=(100, 0, 0))
    assert contract(e, replace(a, prices={"GB": (50, 0, 0)}), OPEN)["pv"] == -1500
    v = contract(e, replace(a, prices={"GB": (-1, 0, 0)}, rate=0.06), OPEN)
    assert -6600 < v["pv"] < -6599 and v["capture_rate"] is None
    assert contract(replace(e, quantity=(0, 0, 0)), a, OPEN)["capture"] is None


@pytest.mark.parametrize(
    "change",
    [
        {"prices": {}},
        {"at": OPEN},
        {"at": CLOSE + timedelta(seconds=1)},
        {"eur_gbp": 0},
        {"rate": -1},
        {"profiles": {"S": (1, -1, 2)}},
    ],
)
def test_bad_market(change):
    a, b = markets()
    with pytest.raises(ValueError):
        bridge(*states(power()), a, replace(b, **change))


def test_reporting(tmp_path):
    active, hist, _ = replay(power(), CLOSE)
    reports = events(hist)
    assert [(r["regime"], r["action"]) for r in reports] == [
        ("43", "NEWT"),
        ("45", "NEWT"),
        ("45", "MODI"),
    ]
    assert assessment(power()[0]).startswith("excluded")
    assert assessment(replace(power()[1], party="?")) == "unknown"
    assert valuations(active, None) == []
    rows = bridge(*states(power()), *markets())
    assert valuations(active, rows)[0]["mtm"] == 51
    with pytest.raises(ValueError):
        valuations(active, rows[:1])
    with pytest.raises(ValueError):
        valuations(active, [dict(rows[0], pv=float("nan")), rows[1]])
    path = tmp_path / "log.json"
    repo = Repository(path)
    p = reports[0]
    repo.submit(dict(p, uti=""), p)
    assert len(repo.differences(reports)) == 3
    repo = Repository(path)
    for r in reports:
        repo.submit(r, r)
    repo.submit(p, p)
    assert len(repo.log) == 4 and not repo.differences(reports)
    assert repo.differences([dict(p, strike=0), *reports[1:]]) == [p["id"]]


def test_gas():
    rows = bridge(*states(portfolio()), *curves())
    by = {r["trade"]: r for r in rows}
    g, n, f, t = [by[k] for k in "GNFT"]
    assert (g["cost"], g["pv"], g["cash"], g["pnl"]) == (4110, -120, -100, -10)
    assert (n["opening"], n["pv"], n["pnl"]) == (-150, 210, 360)
    assert (f["opening"], f["pv"], f["cash"]) == (-310, -60, -100)
    assert f["pnl"] == pytest.approx(112) and t["pnl"] == pytest.approx(-56)
    assert sum(r["pnl"] for r in rows if r["commodity"] == "gas") == pytest.approx(406)
    assert all(r["capture"] is None for r in (g, n, f, t))
    pos = positions(rows)
    assert len(pos) == 8
    jan = next(p for p in pos if p["hub"] == "NBP" and "01-12" in p["day"])
    assert jan["net"] == -40 and jan["cover"] == 50 / 90
    assert normalize(100, 87.9213) == pytest.approx((2.93071, 30))


def test_reporting_gas():
    active, hist, _ = replay(portfolio(), CLOSE)
    reports = events(hist)
    assert {r["trade"] for r in reports} == set("HNVT")
    assert [r["detail"] for r in reports if r["regime"] == "EU"] == ["TTFG", "OTHR"]
    assert {
        r["trade"] for r in valuations(active, bridge(*states(portfolio()), *curves()))
    } == set("HNVT")
    assert all(r["underlying"] == "gas" for r in reports if r["trade"] == "N")


@pytest.mark.parametrize(
    "date,hours", [("2027-03-27", 23), ("2027-10-30", 25), ("2027-07-01", 24)]
)
def test_days(date, hours):
    start, end = interval("NBP", date)
    assert (start, end) == interval("TTF", date)
    assert end - start == timedelta(hours=hours)
    assert interval("GB", date)[1] - interval("GB", date)[0] == timedelta(minutes=30)


def test_recovery(tmp_path):
    with pytest.raises(InterruptedError):
        run(tmp_path, interrupt=True)
    assert not (tmp_path / "curated.json").exists()
    data = run(tmp_path)
    assert data == run(tmp_path)
    assert data["accepted"] == 11 and len(data["reports"]) == 12
    assert data["totals"]["all"]["pnl"] == pytest.approx(490.25)
    assert json.loads((tmp_path / "manifest.json").read_text())["status"] == "complete"
    data["rows"][0]["pv"] += 1
    assert parity(data["rows"], []) == ["obligations", "D"]
    with pytest.raises(ValueError):
        run(tmp_path, extract=power())


def test_blocked(tmp_path):
    a, b = curves()
    with pytest.raises(ValueError):
        run(tmp_path, (a, replace(b, prices={})))
    assert len(Repository(tmp_path / "attempts.json").accepted()) == 7
    assert not (tmp_path / "valuations.json").exists()
    assert (
        json.loads((tmp_path / "manifest.json").read_text())["status"] == "incomplete"
    )
    assert run(tmp_path)["accepted"] == 11


def test_quarantine(tmp_path):
    with pytest.raises(ValueError):
        run(tmp_path, extract=[replace(power()[1], unit="therm")])
    assert json.loads((tmp_path / "quarantine.json").read_text())
    assert not (tmp_path / "attempts.json").exists()


def test_contract_codes():
    from energy_market.posttrade.reports import rejection

    reports = events(replay(portfolio(), CLOSE)[1])
    for p in reports:
        assert rejection(p) is None
        assert rejection(dict(p, spec="bad"))
        if p["regime"] == "EU":
            assert rejection(dict(p, rate_unit="MWh"))
            assert p["rate"] == ([25, 20, 10] if p["trade"] == "T" else [2, 4, 2])
        else:
            assert p["wire_unit"] == "MWHO"
            assert rejection(dict(p, wire_unit="MWAT"))
    assert rejection(dict(reports[0], action="VALU", mtm=0))


def test_retry_limit(tmp_path):
    repo = Repository(tmp_path / "attempts.json")
    p = events(replay(power(), CLOSE)[1])[0]
    for _ in range(3):
        repo.submit(dict(p, currency="USD"), p)
    with pytest.raises(ValueError):
        repo.submit(p, p)
    assert repo.differences([p]) and not repo.accepted()


def test_fx_and_profiles():
    old, new = states(portfolio())
    a, b = curves()
    eur = bridge(old, new, a, b, "EUR")
    assert sum(r["pnl"] for r in eur) == pytest.approx(
        (298.9 - 133.65) / 0.85 + 325 / 0.8
    )
    assert next(e for e in portfolio(2) if e.trade == "G").quantity == (200, 160, 60)


def test_roll():
    old = power()[1]
    rolled = replace(old, action="roll-out", version=2)
    new = replace(old, trade="H2")
    state, _, bad = replay([power()[0], old, rolled, new], CLOSE)
    assert not bad and set(state) == {"S", "H2"}


def test_bad_financial_reference(tmp_path):
    a, b = curves()
    with pytest.raises(ValueError, match="financial comparison"):
        run(tmp_path, (a, replace(b, eur_gbp=1.0)))
    assert not (tmp_path / "valuations.json").exists()
    assert not (tmp_path / "curated.json").exists()
    assert run(tmp_path)["accepted"] == 11
    snapshot = (tmp_path / "manifest.json").read_bytes()
    with pytest.raises(ValueError):
        run(tmp_path, (a, replace(b, at=OPEN)))
    assert (tmp_path / "manifest.json").read_bytes() == snapshot


def test_delayed_ack(tmp_path):
    run(tmp_path)
    repo = Repository(tmp_path / "attempts.json")
    repo.acknowledge(repo.log[0])
    assert len(repo.accepted()) == 11 and len(repo.log) == 12
    with pytest.raises(ValueError):
        repo.acknowledge(dict(repo.log[0], attempt=4))


def test_bad_time_and_hedge():
    e, h = power()[:2]
    assert replay([replace(e, recorded=OPEN.replace(tzinfo=None))], OPEN)[2]
    assert replay([h], OPEN)[2]


def test_new_and_restatement():
    a, b = markets()
    before, after = states(power())
    assert bridge({}, after, a, b)[0]["explain"]["lifecycle"] == -43
    after["H"] = replace(after["H"], strike=72, effective=CLOSE)
    with pytest.raises(ValueError, match="restatement"):
        bridge(before, after, a, b)
