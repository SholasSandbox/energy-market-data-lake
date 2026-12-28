// Render the repaired snapshot with the same components used by the overview.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import React from 'react';
import {renderToStaticMarkup} from 'react-dom/server';
import {createServer} from 'vite';

const snapshot = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const server = await createServer({server: {middlewareMode: true}});
try {
  const {WeeklySnapshotStrip, AiSnapshotPanel} = await server.ssrLoadModule('/src/App.tsx');
  const render = component => renderToStaticMarkup(React.createElement(component, {snapshot, sourceLabel: 'Weekly'}));
  const overview = render(WeeklySnapshotStrip);
  const detail = render(AiSnapshotPanel);
  const news = overview.split('<article').find(card => card.includes('Curated energy news'));
  assert.ok(news && !news.includes(snapshot.metadata.latest_date));
  assert.ok(news.includes(snapshot.news_articles.length + ' displayed'));
  assert.match(news, /[0-9]+ selected for model input/);
  assert.ok(overview.includes(snapshot.metadata.latest_date + ' · Daily mean'));
  assert.ok(overview.includes(snapshot.metadata.latest_date + ' · Daily peak'));
  assert.ok(detail.includes('Electricity ' + snapshot.metadata.latest_date));
  for (const article of snapshot.news_articles) assert.ok(detail.includes('Published ' + article.published_at.slice(0, 10)));
  for (const source of snapshot.insights[0].sources.filter(s => s.label.startsWith('Elexon |'))) {
    assert.ok(detail.includes('href="' + source.url + '"'));
    assert.ok(detail.includes(source.label));
  }
  assert.doesNotMatch(overview + detail, /dashboard-data\.json|local demo|s3:\/\/|arn:aws:/i);
  console.log('Overview, news dates, public citations and provenance passed.');
} finally {
  await server.close();
}
