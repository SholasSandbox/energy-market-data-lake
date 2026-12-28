import { useEffect, useState } from "react";
export type TrendDay = { date: string; expected_periods: number; price_periods: number; demand_periods: number; price_gbp_mwh: number | null; demand_mw: number | null; price_gbp_mwh_ma7: number | null; demand_mw_ma7: number | null };
type Trends = { schema_version: string; commodity: string; source_date: string; window_days: number; points: TrendDay[] };
const numberOrNull = (v: unknown) => v === null || (typeof v === "number" && Number.isFinite(v));
export function validTrends(p: Trends, expectedDate?: string): boolean {
  if (p.schema_version !== "power_trends_v1" || p.commodity !== "electricity" || p.window_days !== 7 || (expectedDate && p.source_date !== expectedDate) || p.points?.length !== 14 || p.points[13].date !== p.source_date) return false;
  return p.points.every((day,i) => {
    if (!Number.isFinite(Date.parse(day.date)) || (i>0 && Date.parse(day.date)-Date.parse(p.points[i-1].date)!==86400000) || ![46,48,50].includes(day.expected_periods)) return false;
    for (const key of ["price_gbp_mwh","demand_mw"] as const) {
      const value=day[key], average=day[`${key}_ma7`];
      if (!numberOrNull(value)||!numberOrNull(average)||(key==="demand_mw" && value!==null && value<0)) return false;
      const coverage=key==="demand_mw"?day.demand_periods:day.price_periods;
      if(value!==null && coverage!==day.expected_periods)return false;
      const window=p.points.slice(Math.max(0,i-6),i+1).map(d=>d[key]);
      const complete=window.length===7 && window.every(v=>typeof v==="number" && Number.isFinite(v));
      if(!complete && average!==null)return false;
      if(complete && (average===null || Math.abs(average-window.reduce<number>((sum,v)=>sum+(v??0),0)/7)>1e-7))return false;
    }
    return true;
  });
}
export function PowerTrends({expectedDate}:{expectedDate?:string}) {
  const [data,setData]=useState<Trends|null>(null);const [failed,setFailed]=useState(false);
  useEffect(()=>{const abort=new AbortController();setData(null);setFailed(false);
    fetch(`${import.meta.env.BASE_URL}power_trends_v1.json`,{cache:"no-store",signal:abort.signal})
      .then(r=>{if(!r.ok)throw Error('unavailable');return r.json();})
      .then((p:Trends)=>{if(!validTrends(p,expectedDate))throw Error('invalid');if(!abort.signal.aborted)setData(p);})
      .catch(()=>{if(!abort.signal.aborted)setFailed(true);});return()=>abort.abort();
  },[expectedDate]);
  if(!data)return <section className="panel"><h2>GB Power — 7-day moving averages</h2><p>{failed?'History unavailable. Seven complete consecutive days are required; no averages have been invented.':'Loading daily electricity history…'}</p></section>;
  return <section className="power-trends-section" aria-label="GB electricity daily means and seven-day moving averages">
    <div className="history-caption"><strong>GB Power · 7-day moving averages</strong><span>{data.points[0].date} to {data.source_date} · refreshed weekly</span></div>
    <div className="power-trends-grid"><TrendPlot points={data.points} metric="price_gbp_mwh"/><TrendPlot points={data.points} metric="demand_mw"/></div>
    <p className="power-definition">Each moving average uses seven consecutive complete daily means, including the selected day. Equal weight per calendar day. Missing days remain gaps. ITSDO demand is daily mean MW, distinct from the daily peak above.</p>
  </section>;
}
export function TrendPlot({points,metric}:{points:TrendDay[];metric:"price_gbp_mwh"|"demand_mw"}) {
  const [selected,setSelected]=useState(points.length-1);const demand=metric==="demand_mw";
  const averageKey=`${metric}_ma7` as const;const unit=demand?'MW':'£/MWh';
  const fmt=(n:number|null)=>n===null?'Unavailable':demand?n.toLocaleString('en-GB',{maximumFractionDigits:0}):`£${n.toFixed(2)}`;
  const values=points.flatMap(p=>[p[metric],p[averageKey]]).filter((v):v is number=>v!==null);
  const min=values.length?Math.min(...values):0,max=values.length?Math.max(...values):1,pad=Math.max((max-min)*.15,1);
  const low=min-pad,high=max+pad,left=58,right=536,top=20,bottom=190;
  const x=(i:number)=>left+i*(right-left)/(points.length-1),y=(v:number)=>bottom-(v-low)/(high-low)*(bottom-top);
  const path=(key:typeof metric|typeof averageKey)=>{let active=false;return points.map((p,i)=>{const v=p[key];if(v===null){active=false;return '';}const command=active?'L':'M';active=true;return `${command}${x(i)},${y(v)}`;}).join(' ');};
  const point=points[selected],last=points[points.length-1];
  return <article className={`panel trend-plot ${demand?'demand-trend':'price-trend'}`}>
    <div className="power-day-heading"><div><div className="label">Electricity · {demand?'ITSDO daily mean demand':'System buy daily mean price'}</div><h2>{demand?'Demand':'Price'} · 7-day average</h2></div><strong className="trend-latest">{fmt(last[averageKey])}<small>{unit}</small></strong></div>
    <div className="trend-legend"><span>Daily mean</span><strong>7-day moving average</strong></div>
    <svg viewBox="0 0 570 240" role="img" aria-label={`${demand?'Demand MW':'System buy price GBP per MWh'} daily means and seven-day moving average`}>
      {[0,1,2,3].map(i=><g key={i}><line x1={left} x2={right} y1={top+i*(bottom-top)/3} y2={top+i*(bottom-top)/3} className="power-grid"/><text x={left-7} y={top+i*(bottom-top)/3+4} textAnchor="end">{(high-i*(high-low)/3).toLocaleString('en-GB',{maximumFractionDigits:0})}</text></g>)}
      <text x={left} y={12}>{unit}</text><path d={path(metric)} className="trend-daily"/><path d={path(averageKey)} className="trend-average"/>
      {points.map((p,i)=>p[averageKey]===null?null:<circle key={i} cx={x(i)} cy={y(p[averageKey]!)} r={3} className="trend-dot"/>)}
      <line x1={x(selected)} x2={x(selected)} y1={top} y2={bottom} className="power-selected"/>
      {points.map((p,i)=><rect key={i} x={x(i)-15} y={top} width={30} height={bottom-top} fill="transparent" onPointerEnter={()=>setSelected(i)} onClick={()=>setSelected(i)}><title>{`${p.date}: daily ${fmt(p[metric])} ${unit}; 7-day ${fmt(p[averageKey])} ${unit}`}</title></rect>)}
      {[0,3,6,9,13].map(i=><text key={i} x={x(i)} y={bottom+24} textAnchor="middle">{points[i].date.slice(5)}</text>)}
    </svg>
    <label className="power-interval-slider">Inspect day<input type="range" min={0} max={points.length-1} value={selected} onChange={e=>setSelected(Number(e.target.value))}/></label>
    <div className="power-interval-readout" aria-live="polite"><strong>{point.date}</strong><span>Daily <b>{fmt(point[metric])} {unit}</b></span><span>7-day <b>{fmt(point[averageKey])} {unit}</b></span></div>
  </article>;
}
