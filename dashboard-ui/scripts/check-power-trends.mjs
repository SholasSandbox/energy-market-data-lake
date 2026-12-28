import {createServer} from 'vite';
import React from 'react';
import {renderToStaticMarkup} from 'react-dom/server';
import fs from 'node:fs';
const points=Array.from({length:14},(_,i)=>({date:new Date(Date.UTC(2026,11,8+i)).toISOString().slice(0,10),expected_periods:48,price_periods:48,demand_periods:48,price_gbp_mwh:i+1,demand_mw:(i+1)*1000,price_gbp_mwh_ma7:i<6?null:i-2,demand_mw_ma7:i<6?null:(i-2)*1000}));
const data=process.argv[2]?JSON.parse(fs.readFileSync(process.argv[2],'utf8')):{schema_version:'power_trends_v1',commodity:'electricity',window_days:7,source_date:points.at(-1).date,points};
const expectedDate=process.argv[3] ?? data.source_date;
const server=await createServer({server:{middlewareMode:true}});
try {
 const {TrendPlot,validTrends}=await server.ssrLoadModule('/src/PowerTrends.tsx');
 if(!validTrends(data,expectedDate))throw Error('Valid real/deterministic trends rejected');
 const changed=structuredClone(data);changed.points[13].demand_mw_ma7+=100;
 if(validTrends(changed))throw Error('Incorrect average accepted');
 if(validTrends(data,data.points[0].date))throw Error('Wrong source day accepted');
 for(const metric of ['price_gbp_mwh','demand_mw']) {
  const html=renderToStaticMarkup(React.createElement(TrendPlot,{points:data.points,metric}));
  for(const s of ['Electricity','7-day average','trend-daily','trend-average','type="range"',expectedDate])if(!html.includes(s))throw Error(`Missing ${s}`);
  if(html.includes('NaN')||html.includes('Infinity'))throw Error('Invalid coordinates');
  if((html.match(/class="trend-dot"/g)||[]).length!==data.points.filter(p=>p[metric+'_ma7']!==null).length)throw Error('Moving average shown before seven complete days');
 }
 const gap=structuredClone(data);gap.points[7].price_gbp_mwh=null;
 for(let i=7;i<14;i++)gap.points[i].price_gbp_mwh_ma7=null;
 if(!validTrends(gap))throw Error('Honest metric gap rejected');
 console.log('Moving-average charts passed: exact seven-day validation, separate price/demand units, lead-in gaps and interval control.');
} finally {await server.close();}
