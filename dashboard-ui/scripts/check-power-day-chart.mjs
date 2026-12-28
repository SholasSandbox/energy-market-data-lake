// Offline component rendering check; optional path accepts the real validated profile.
import { createServer } from 'vite';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import fs from 'node:fs';
const points=Array.from({length:48},(_,i)=>({settlement_period:i+1,start_utc:new Date(Date.UTC(2026,11,21,0,i*30)).toISOString(),local_time:`${String(Math.floor(i/2)).padStart(2,'0')}:${i%2?'30':'00'} GMT`,buy_price_gbp_mwh:i-20,sell_price_gbp_mwh:i-22,demand_mw:30000+i*100}));
const fixture={schema_version:'power_profile_v1',commodity:'electricity',source_date:'2026-12-21',expected_periods:48,demand_periods:48,points,sources:{prices:'',demand:''}};
const profile=process.argv[2]?JSON.parse(fs.readFileSync(process.argv[2],'utf8')):fixture;
const count=profile.expected_periods;
const expectedDate=process.argv[3] ?? profile.source_date;
if(profile.source_date!==expectedDate || ![46,48,50].includes(count) || profile.points.length!==count)throw Error('Wrong profile day or coverage');
const server=await createServer({server:{middlewareMode:true}});
try {
 const {PowerProfilePlot}=await server.ssrLoadModule('/src/PowerDayChart.tsx');
 for (const selected of [0,Math.floor(count/2),count-1]) {
  const html=renderToStaticMarkup(React.createElement(PowerProfilePlot,{profile,selected,onSelect(){}}));
  for(const label of ['Electricity','Great Britain','£/MWh','MW','not traded energy volume','Europe/London',expectedDate,`${count}/${count} price periods`,`${profile.demand_periods}/${count} ITSDO`,'power-buy-line','power-sell-line','power-demand-bar','type="range"']) if(!html.includes(label)) throw Error(`Missing ${label}`);
  if((html.match(/class="power-demand-bar"/g)||[]).length!==profile.demand_periods) throw Error('Demand bar count');
  if(html.includes('NaN')||html.includes('Infinity')) throw Error('Invalid coordinates');
  const point=profile.points[selected];
  if(!html.includes(`SP ${point.settlement_period}`)||!html.includes(`£${point.buy_price_gbp_mwh.toFixed(2)}/MWh`))throw Error('Selected interval price mismatch');
 }
 const missing={...profile,demand_periods:0,points:profile.points.map(p=>({...p,demand_mw:null}))};
 const html=renderToStaticMarkup(React.createElement(PowerProfilePlot,{profile:missing,selected:0,onSelect(){}}));
 if(html.includes('class="power-demand-bar"')||!html.includes('Unavailable'))throw Error('Missing demand falsely drawn');
 console.log('Power chart rendering passed: axes, commodity, aligned bars, selected interval values, missing demand.');
} finally {await server.close();}
