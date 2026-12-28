import { useEffect, useState } from "react";

type Point = { settlement_period: number; start_utc: string; local_time: string; buy_price_gbp_mwh: number; sell_price_gbp_mwh: number; demand_mw: number | null };
type Profile = { schema_version: string; commodity: string; source_date: string; expected_periods: number; demand_periods: number; points: Point[]; sources: {prices: string; demand: string} };
const money = (n: number) => `£${n.toFixed(2)}`;
const mw = (n: number) => n.toLocaleString("en-GB", {maximumFractionDigits: 0});

export function PowerDayChart({ expectedDate }: { expectedDate?: string }) {
  const [profile, setProfile] = useState<Profile | null>(null);
  const [selected, setSelected] = useState(0);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    const abort = new AbortController(); setProfile(null); setFailed(false);
    fetch(`${import.meta.env.BASE_URL}power_profile_v1.json`, {cache: "no-store", signal: abort.signal})
      .then(r => {if (!r.ok) throw Error("unavailable"); return r.json();})
      .then((p: Profile) => {
        if (p.schema_version !== "power_profile_v1" || p.commodity !== "electricity" || (expectedDate && p.source_date !== expectedDate) || ![46,48,50].includes(p.expected_periods) || p.points?.length !== p.expected_periods || p.points.some((r,i) => r.settlement_period !== i+1 || !Number.isFinite(r.buy_price_gbp_mwh) || !Number.isFinite(r.sell_price_gbp_mwh) || (r.demand_mw !== null && (!Number.isFinite(r.demand_mw) || r.demand_mw < 0)) || !Number.isFinite(Date.parse(r.start_utc))) || p.points.filter(r => r.demand_mw !== null).length !== p.demand_periods) throw Error("invalid profile");
        if (!abort.signal.aborted) {setProfile(p);setSelected(0);}
      }).catch(() => {if (!abort.signal.aborted) setFailed(true);});
    return () => abort.abort();
  }, [expectedDate]);
  if (!profile) return <section className="panel" role="status"><h2>GB Power — Half-hourly Price &amp; Demand</h2><p>{failed ? "Intraday data unavailable. No historical or sample prices substituted." : "Loading electricity settlement periods…"}</p></section>;
  return <PowerProfilePlot profile={profile} selected={selected} onSelect={setSelected} />;
}

export function PowerProfilePlot({profile, selected, onSelect}: {profile: Profile; selected: number; onSelect: (index: number) => void}) {
  const pts=profile.points, W=1000, H=360, left=65, right=920, top=28, bottom=300;
  const low=Math.min(...pts.map(p=>Math.min(p.buy_price_gbp_mwh,p.sell_price_gbp_mwh)));
  const high=Math.max(...pts.map(p=>Math.max(p.buy_price_gbp_mwh,p.sell_price_gbp_mwh)));
  const padding=Math.max((high-low)*0.12,5), pmin=low-padding, pmax=high+padding;
  const dmax=Math.max(10000,Math.ceil(Math.max(...pts.map(p=>p.demand_mw ?? 0))/10000)*10000);
  const x=(i:number)=>left+(i+.5)*(right-left)/pts.length;
  const py=(v:number)=>bottom-(v-pmin)/(pmax-pmin)*(bottom-top);
  const dy=(v:number)=>bottom-v/dmax*(bottom-top);
  const path=(key:"buy_price_gbp_mwh"|"sell_price_gbp_mwh")=>pts.map((p,i)=>`${i?'L':'M'}${x(i)},${py(p[key])}`).join(' ');
  const current=pts[Math.min(selected,pts.length-1)];
  const min=pts.reduce((a,b)=>a.buy_price_gbp_mwh<b.buy_price_gbp_mwh?a:b);
  const max=pts.reduce((a,b)=>a.buy_price_gbp_mwh>b.buy_price_gbp_mwh?a:b);
  const demandPoints=pts.filter(p=>p.demand_mw!==null);
  const peak=demandPoints.length?demandPoints.reduce((a,b)=>(a.demand_mw ?? 0)>(b.demand_mw ?? 0)?a:b):null;
  const coincident=pts.every(p=>p.buy_price_gbp_mwh===p.sell_price_gbp_mwh);
  return <section className="panel power-day-panel">
    <div className="power-day-heading"><div><div className="label">Electricity · Great Britain · {profile.source_date}</div><h2>Half-hourly Price &amp; Demand</h2></div><span className="chip">{pts.length}/{profile.expected_periods} price periods · {profile.demand_periods}/{profile.expected_periods} ITSDO</span></div>
    <div className="power-day-facts"><span>Buy low <strong>{money(min.buy_price_gbp_mwh)}</strong> at {min.local_time}</span><span>Buy high <strong>{money(max.buy_price_gbp_mwh)}</strong> at {max.local_time}</span><span>Peak demand <strong>{peak ? `${mw(peak.demand_mw!)} MW` : "unavailable"}</strong>{peak ? ` at ${peak.local_time}` : ""}</span></div>
    <div className="power-chart-legend"><span className="buy-key">System buy £/MWh</span><span className="sell-key">System sell £/MWh</span><span className="demand-key">ITSDO demand MW</span>{coincident ? <small>Buy and sell prices coincide for this day.</small> : null}</div>
    <svg className="power-day-chart" viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`GB electricity prices and transmission demand by half-hour on ${profile.source_date}`}>
      <title>GB Power — Half-hourly Price and Demand</title><desc>Left axis: system buy and sell imbalance prices in pounds per MWh. Right axis: transmission demand in MW, shown as bars. Select a settlement period below for exact values.</desc>
      {[0,1,2,3,4].map(i=><g key={i}><line x1={left} x2={right} y1={top+i*(bottom-top)/4} y2={top+i*(bottom-top)/4} className="power-grid"/><text x={left-10} y={top+i*(bottom-top)/4+4} textAnchor="end">{(pmax-i*(pmax-pmin)/4).toFixed(0)}</text><text x={right+10} y={top+i*(bottom-top)/4+4}>{mw(dmax-i*dmax/4)}</text></g>)}
      <text x={left} y={15}>£/MWh</text><text x={right+10} y={15}>MW</text>
      {pts.map((p,i)=>p.demand_mw===null?null:<rect key={i} x={x(i)-(right-left)/pts.length*.35} y={dy(p.demand_mw)} width={(right-left)/pts.length*.7} height={bottom-dy(p.demand_mw)} className="power-demand-bar"/>)}
      {pmin<0 && pmax>0 ? <line x1={left} x2={right} y1={py(0)} y2={py(0)} className="power-zero"/> : null}
      <path d={path('buy_price_gbp_mwh')} className="power-buy-line"/><path d={path('sell_price_gbp_mwh')} className="power-sell-line"/>
      <line x1={x(selected)} x2={x(selected)} y1={top} y2={bottom} className="power-selected"/>
      <circle cx={x(selected)} cy={py(current.buy_price_gbp_mwh)} r={5} className="power-selected-dot"/>
      {pts.map((p,i)=><rect key={`hit${i}`} x={left+i*(right-left)/pts.length} y={top} width={(right-left)/pts.length} height={bottom-top} fill="transparent" onPointerEnter={()=>onSelect(i)} onClick={()=>onSelect(i)}><title>{`${p.local_time}: buy ${money(p.buy_price_gbp_mwh)}/MWh; sell ${money(p.sell_price_gbp_mwh)}/MWh; demand ${p.demand_mw===null?'unavailable':`${mw(p.demand_mw)} MW`}`}</title></rect>)}
      {pts.map((p,i)=>i%8===0 || i===pts.length-1 ? <text key={`time${i}`} x={x(i)} y={bottom+24} textAnchor="middle">{p.local_time}</text> : null)}
      <text x={(left+right)/2} y={H-9} textAnchor="middle">Settlement start · Europe/London (half-hour periods)</text>
    </svg>
    <label className="power-interval-slider">Inspect settlement period <input type="range" min={1} max={pts.length} value={selected+1} onChange={e=>onSelect(Number(e.target.value)-1)}/></label>
    <div className="power-interval-readout" aria-live="polite"><strong>SP {current.settlement_period} · {current.local_time}</strong><span>Buy <b>{money(current.buy_price_gbp_mwh)}/MWh</b></span><span>Sell <b>{money(current.sell_price_gbp_mwh)}/MWh</b></span><span>Demand <b>{current.demand_mw===null?'Unavailable':`${mw(current.demand_mw)} MW`}</b></span></div>
    <p className="power-definition">Elexon system imbalance prices and initial transmission system demand (ITSDO). Demand is power in MW, not traded energy volume. Source day {profile.source_date}; refreshed weekly, not a live feed.</p>
  </section>;
}
