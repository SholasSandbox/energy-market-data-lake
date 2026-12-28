"""Offline weekly publication regressions and optional replay of saved observations."""
import datetime as dt
import hashlib
import io
import json
import math
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market import weekly_refresh as weekly
from energy_market.ai_orchestration import validate_payload
from energy_market.mistral_small_runtime import select_bundle
from energy_market.news_ai import is_public_source_url
from energy_market.retirement_candidates import validate_candidate_text
from check_power_profile import fixtures


class Publication(unittest.TestCase):
    def setUp(self):
        self.day = '2026-12-27'
        self.run = 'ai-insight-20261228T073335Z-12345678'
        path = f's3://private/curated/source=weekly_refresh/date={self.day}/payload.json'
        self.record = dict(date=self.day, source='elexon', region='gb', source_reference=path,
                           demand_mw=30048, system_buy_price_gbp_mwh=4.5)
        self.coverage = dict(source_date=self.day, expected_periods=48, price_periods=48,
                             demand_periods=48, demand_dataset='ITSDO', curated_demand_periods=27,
                             limitation='Daily ITSDO peak and mean system buy price.')
        self.summary = dict(weekly_input_coverage=self.coverage, source_articles=13, model_articles=2)
        self.articles = [
            dict(publisher='News', title=f'Article {n}', summary='Energy', url=f'https://example.org/{n}',
                 published_at=f'2026-12-{28-n:02}T00:00:00Z', source_reference='s3://private/feed')
            for n in range(13)
        ]
        self.analysis = dict(
            energy_references=[dict(source='elexon', metric=name, reference=path)
                               for name in ('system_buy_price_gbp_mwh', 'demand_mw')],
            news_references=[{k: self.articles[0][k] for k in ('title', 'url', 'publisher')}],
            id='weekly', title='Electricity', summary='Daily summary')

    def build(self):
        return weekly.build_weekly_snapshot({'records': [self.record]}, {'articles': self.articles},
                                            {'insights': [self.analysis]}, self.summary, self.run)

    def test_profile_citations_dates_counts_and_safety(self):
        snapshot = self.build()
        self.assertEqual(validate_payload(snapshot, 'dashboard_snapshot'), [])
        price, demand, news = snapshot['insights'][0]['sources']
        for source in (price, demand):
            self.assertTrue(is_public_source_url(source['url']))
            self.assertEqual(source['url'], f'/snapshots/run_id={self.run}/power_profile_v1.json')
            self.assertIn(self.day, source['label'])
        self.assertIn('mean system buy', price['label'])
        self.assertIn('peak transmission', demand['label'])
        self.assertIn('2026-12-28', news['label'])
        self.assertEqual(news['url'], self.articles[0]['url'])
        card = snapshot['summary_cards'][2]
        self.assertEqual(card['value'], '13')
        self.assertEqual(card['trend'], '12 displayed · 2 selected for model input')
        self.assertNotRegex(json.dumps(snapshot).lower(), 's3://|local demo|dashboard-data.json')
        self.assertFalse(is_public_source_url('/snapshots/run_id=../power_profile_v1.json'))

    def test_stale_day_or_reference(self):
        self.coverage['source_date'] = '2026-12-26'
        with self.assertRaisesRegex(ValueError, 'date'):
            self.build()
        self.coverage['source_date'] = self.day
        self.analysis['energy_references'][0]['reference'] = 'dashboard-data.json'
        with self.assertRaisesRegex(ValueError, 'reference'):
            self.build()

    def test_wrong_or_missing_metric(self):
        self.analysis['energy_references'].pop()
        with self.assertRaisesRegex(ValueError, 'citation'):
            self.build()
        self.analysis['energy_references'][0]['metric'] = 'system_sell_price_gbp_mwh'
        with self.assertRaisesRegex(ValueError, 'reference'):
            self.build()

    def test_missing_or_inconsistent_selection_never_inferred_from_citations(self):
        for count in (None, True, 0, 14):
            self.summary['model_articles'] = count
            with self.assertRaisesRegex(ValueError, 'selection'):
                self.build()

    def test_unsafe_article_or_private_prose(self):
        self.articles[2]['url'] = 'javascript:alert(1)'
        with self.assertRaisesRegex(ValueError, 'unsafe'):
            self.build()
        self.articles[2]['url'] = 'https://example.org/2'
        self.analysis['summary'] = 'See s3://private/source'
        with self.assertRaisesRegex(ValueError, 'private'):
            self.build()

    def test_price_only_never_cites_unavailable_demand(self):
        self.record['demand_mw'] = None
        self.coverage['demand_periods'] = 0
        with self.assertRaisesRegex(ValueError, 'reference'):
            self.build()
        self.analysis['energy_references'].pop()
        snapshot = self.build()
        self.assertEqual(snapshot['summary_cards'][1]['value'], 'n/a')
        self.assertEqual(len(snapshot['insights'][0]['sources']), 2)

    def test_bad_profile_blocks_writes(self):
        prices, demand = fixtures(self.day)
        for series, reason in [(demand[:-1], 'incomplete'), (demand, 'demand source'), (demand, 'price source')]:
            if reason == 'demand source':
                self.record['demand_mw'] += 1
            if reason == 'price source':
                self.record['system_buy_price_gbp_mwh'] += 1
            s3 = Mock()
            s3.get_object.side_effect = [{'Body': io.BytesIO(json.dumps(rows).encode())}
                                         for rows in (prices, series)]
            with self.assertRaisesRegex(ValueError, reason):
                weekly.publish_power_profile(s3, 'public', self.day, self.run, self.record)
            s3.put_object.assert_not_called()


def replay(folder, observation):
    """Rebuild a candidate from private local captures. Never call an AWS or model API."""
    def read(name):
        return json.loads((folder / (name + '.json')).read_bytes())

    state = json.loads(read('execution')['output'])
    assert state['run_id'] == observation['execution']['run_id']
    summary = state['summary']
    energy, news, bundle, insight = (read(k) for k in ('energy_input', 'news_summary', 'ai_input_bundle', 'ai_insight'))
    assert energy == bundle['energy_input'] and news == bundle['news_summary']
    selected, _, counts = select_bundle(bundle, as_of=dt.datetime.fromisoformat(insight['generated_at']))
    assert all(summary[k] == value for k, value in counts.items())
    assert validate_candidate_text(json.dumps(insight), selected) == insight
    candidate = weekly.build_weekly_snapshot(energy, news, insight, summary, state['run_id'])
    assert not validate_payload(candidate, 'dashboard_snapshot')
    for name, digest in observation['publication']['sha256'].items():
        assert hashlib.sha256((folder / f'{name}-immutable.json').read_bytes()).hexdigest() == digest
    old = read('dashboard_snapshot_v1-immutable')
    for field in ('id', 'title', 'summary', 'risk_level', 'confidence'):
        assert candidate['insights'][0][field] == old['insights'][0][field]
    assert candidate['news_articles'] == old['news_articles']
    assert candidate['summary_cards'][:2] == old['summary_cards'][:2]
    quality = observation['data_quality']
    day = quality['source_date']
    for key in ('price', 'demand'):
        assert read(f'raw-{key}-metadata')['VersionId'] == quality[f'{key}_version_id']
    report = read('provenance')
    assert read('provenance-metadata')['VersionId'] == quality['provenance_version_id']
    assert report['coverage'] == summary['weekly_input_coverage']
    assert report['sources']['demand_version_id'] == quality['demand_version_id']
    assert energy['records'][0]['source_reference'] == quality['provenance_report']
    profile = read('power_profile_v1-immutable')
    rebuilt = weekly.build_power_profile(read('raw-price'), read('raw-demand'), day)
    assert profile == {**rebuilt, 'generated_at': profile['generated_at']}
    assert profile['demand_periods'] == profile['expected_periods'] == quality['expected_periods']
    mean = math.fsum(p['buy_price_gbp_mwh'] for p in profile['points']) / len(profile['points'])
    peak = max(p['demand_mw'] for p in profile['points'])
    assert math.isclose(mean, report['daily_mean_system_buy_price_gbp_mwh'], rel_tol=1e-12)
    assert peak == report['daily_peak_transmission_demand_mw']
    assert candidate['summary_cards'][0]['value'] == f'{mean:,.2f} GBP/MWh'
    assert candidate['summary_cards'][1]['value'] == f'{peak:,.2f} MW'
    refs = candidate['insights'][0]['sources']
    for source in refs[:len(insight['insights'][0]['energy_references'])]:
        assert source['url'] == '/' + weekly.profile_key(state['run_id']) and day in source['label']
    history = read('power-history')
    assert history['price_version_ids'][day] == quality['price_version_id']
    prices = {d: read('history-price-' + d) for d in history['price_version_ids']}
    trends = weekly.build_power_trends(prices, history['demand_raw'], day)
    # Python 3.12+ sums floats differently from the deployed 3.11 runtime.
    saved = read('power_trends_v1-immutable')
    assert saved == history['profile']
    assert saved == {**trends, 'generated_at': saved['generated_at'], 'points': saved['points']}
    for actual, expected in zip(trends['points'], saved['points'], strict=True):
        assert actual.keys() == expected.keys()
        for key, value in expected.items():
            if isinstance(value, float):
                assert math.isclose(actual[key], value, rel_tol=1e-12, abs_tol=1e-9)
            else:
                assert actual[key] == value
    assert len(prices) == 14 and all(p['expected_periods'] == p['price_periods'] == p['demand_periods']
                                     for p in trends['points'])
    assert math.isclose(trends['points'][-1]['price_gbp_mwh'], mean, rel_tol=1e-12)
    assert math.isclose(trends['points'][-1]['demand_mw'], quality['daily_mean_itsdo_mw'], rel_tol=1e-12)
    assert not any(token in json.dumps(candidate) for token in
                   ['local demo', 'dashboard-data.json', *[quality[k+'_version_id'] for k in ('price','demand','provenance')]])
    return candidate


if __name__ == '__main__':
    if sys.argv[1:2] == ['--replay']:
        if not __debug__:
            raise RuntimeError('Replay requires enabled assertions')
        _, _, folder, evidence = sys.argv
        with patch('socket.socket.connect', side_effect=AssertionError('Network forbidden')):
            print(json.dumps(replay(Path(folder), json.loads(Path(evidence).read_text())), indent=2))
    else:
        unittest.main()
