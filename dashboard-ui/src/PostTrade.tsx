import { useEffect, useState } from "react";
import "./posttrade.css";

type Book = "all" | "power" | "gas";
type Trade = {
  trade: string;
  commodity: Book;
  product: string;
  hub: string;
  currency: string;
  party: string;
  version: number;
  volume: number;
  cost: number;
  capture: number | null;
  capture_rate: number | null;
  pv: number;
  pnl: number;
  link: string;
  explain: Record<string, number>;
};
type Total = {
  opening_reporting: number;
  closing_reporting: number;
  realised: number;
  unrealised: number;
  pnl: number;
  explain: Record<string, number>;
};
type Portfolio = {
  run: string;
  asof: string;
  markets: string[];
  synthetic: boolean;
  rows: Trade[];
  totals: Record<Book, Total>;
  accepted: number;
  exceptions: string[];
  positions: {
    commodity: Book;
    hub: string;
    day: string;
    supply: number;
    demand: number;
    exposure: number;
    hedge: number;
    cover: number | null;
    net: number;
  }[];
  reports: {
    payload: { id: string; trade: string };
    status: string;
    reason: string | null;
    attempt: number;
  }[];
  history: {
    source: string;
    trade: string;
    action: string;
    effective: string;
    scope: string;
    quantity: number[];
  }[];
};
type Reference = { name: string; npv: number; strike: number; capture: number };

async function read(file: string) {
  const result = await fetch("./posttrade/" + file + ".json", {
    cache: "no-store",
  });
  if (!result.ok) throw Error(file);
  return result.json();
}
const fmt = (n: number | null) =>
  n === null
    ? "—"
    : n.toLocaleString("en-GB", {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      });
const pct = (n: number | null) => (n === null ? "—" : fmt(n * 100) + "%");

function Grid({ heads, rows }: { heads: string; rows: (string | number)[][] }) {
  return (
    <div className="pt-scroll">
      <table>
        <thead>
          <tr>
            {heads.split("|").map((h) => (
              <th key={h}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>
              {r.map((v, j) => (
                <td key={j}>{v}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Waterfall({ values }: { values: Record<string, number> }) {
  let end = 0;
  const bars = Object.entries(values).map(([name, value]) => {
    const start = end;
    end += value;
    return { name, value, start, end };
  });
  const low = Math.min(0, ...bars.map((b) => b.end));
  const span = Math.max(0, ...bars.map((b) => b.end)) - low || 1;
  return (
    <div>
      {bars.map((b) => (
        <div className="pt-bar" key={b.name}>
          <span>{b.name}</span>
          <div>
            <i
              style={{
                left: (100 * (Math.min(b.start, b.end) - low)) / span + "%",
                width: (100 * Math.abs(b.value)) / span + "%",
                background: b.value < 0 ? "var(--red)" : "var(--teal)",
              }}
            />
          </div>
          <strong>{fmt(b.value)}</strong>
        </div>
      ))}
    </div>
  );
}

export default function PostTrade() {
  const [data, setData] = useState<Portfolio>();
  const [refs, setRefs] = useState<Reference[]>([]);
  const [book, select] = useState<Book>("all");
  const [failed, fail] = useState(false);
  useEffect(() => {
    Promise.all([read("manifest"), read("curated"), read("ppa")])
      .then(([m, d, r]) => {
        if (
          m.status !== "complete" ||
          !m.run ||
          m.run !== d.run ||
          m.asof !== d.asof ||
          m.count !== d.rows.length ||
          !d.synthetic ||
          d.exceptions.length ||
          d.rows.some(
            (row: Trade) =>
              !Number.isFinite(row.pv) || !Number.isFinite(row.pnl),
          )
        )
          throw Error();
        setRefs(r);
        setData(d);
      })
      .catch(() => fail(true));
  }, []);
  if (failed)
    return <p role="alert">Incomplete or mismatched run. Figures withheld.</p>;
  if (!data) return <p>Reading the local snapshot…</p>;
  const total = data.totals[book];
  const selected = (r: { commodity: Book }) =>
    book === "all" || book === r.commodity;
  const rows = data.rows.filter(selected);
  const visible = (r: { trade: string }) =>
    rows.some((t) => t.trade === r.trade);
  return (
    <main className="pt">
      <header>
        <small>SYNTHETIC PORTFOLIO · HISTORICAL DEMO · GBP</small>
        <h1>Daily valuation &amp; P&amp;L</h1>
        <p>
          {data.asof} · {data.markets.join(" → ")} · Run {data.run}
        </p>
        {(["all", "power", "gas"] as const).map((b) => (
          <button key={b} aria-pressed={b === book} onClick={() => select(b)}>
            {b === "all" ? "Portfolio" : b}
          </button>
        ))}
      </header>
      <section className="pt-stats">
        {Object.entries({
          "Daily P&L": total.pnl,
          "Opening MtM": total.opening_reporting,
          "Closing MtM": total.closing_reporting,
          Realised: total.realised,
          Unrealised: total.unrealised,
        }).map(([label, n]) => (
          <div key={label}>
            {label}
            <strong>£{fmt(n)}</strong>
          </div>
        ))}
      </section>
      <section>
        <h2>P&amp;L Explain · GBP</h2>
        <Waterfall values={total.explain} />
      </section>
      <section>
        <h2>Contract values</h2>
        <p>
          Remaining volumes and undiscounted procurement costs. Capture and MtM
          use contract currency.
        </p>
        <Grid
          heads="Trade|Product|Hub|Counterparty|Hedges|CCY|MWh|Cost|Capture/MWh|Rate|MtM|P&L GBP"
          rows={rows.map((r) => [
            r.trade + " v" + r.version,
            r.product,
            r.hub,
            r.party,
            r.link || "—",
            r.currency,
            fmt(r.volume),
            fmt(r.cost),
            fmt(r.capture),
            pct(r.capture_rate),
            fmt(r.pv),
            fmt(r.pnl),
          ])}
        />
        {rows.map((r) => (
          <details key={r.trade}>
            <summary>
              {r.trade} · {r.product} · P&amp;L Explain
            </summary>
            <Waterfall values={r.explain} />
          </details>
        ))}
      </section>
      <section>
        <h2>Delivery exposure · MWh</h2>
        <p>
          Positive exposure gains when prices rise. Cover offsets the signed
          price exposure.
        </p>
        <Grid
          heads="Hub|Delivery|Demand|Supply|Exposure|Hedge|Cover|Residual"
          rows={data.positions
            .filter(selected)
            .map((p) => [
              p.hub,
              p.day,
              p.demand,
              p.supply,
              p.exposure,
              p.hedge,
              pct(p.cover),
              p.net,
            ])}
        />
      </section>
      <section>
        <h2>Trade history</h2>
        <Grid
          heads="Event|Effective|Action|Contract MWh by block|Assessment"
          rows={data.history
            .filter(visible)
            .map((r) => [
              r.source,
              r.effective,
              r.action,
              r.quantity.join(" / "),
              r.scope,
            ])}
        />
      </section>
      <section>
        <h2>Simulated repository</h2>
        <p>
          Whole portfolio · {data.accepted} accepted · {data.exceptions.length}{" "}
          outstanding · Legacy comparison passed
        </p>
        <Grid
          heads="Obligation|Attempt|Decision|Reason"
          rows={data.reports
            .filter((r) => visible(r.payload))
            .map((r) => [r.payload.id, r.attempt, r.status, r.reason || "—"])}
        />
      </section>
      {book !== "gas" && (
        <section>
          <h2>Two-year PPA reference cases</h2>
          <p>
            64 simulated paths per asset, separate from daily results. The
            original comparison uses £60/MWh for both assets.
          </p>
          <Grid
            heads="Asset|Strike GBP/MWh|Mean capture GBP/MWh|Mean NPV GBP"
            rows={refs.map((r) => [
              r.name,
              r.strike,
              fmt(r.capture),
              fmt(r.npv),
            ])}
          />
          <details>
            <summary>Original solar and wind comparison</summary>
            <iframe
              sandbox="allow-scripts"
              title="PPA comparison"
              src="./posttrade/comparison.html"
            />
          </details>
        </section>
      )}
    </main>
  );
}
