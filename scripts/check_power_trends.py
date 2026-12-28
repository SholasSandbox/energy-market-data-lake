"""Offline seven-calendar-day moving average and independent coverage checks."""
import sys,datetime as dt,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from energy_market.weekly_refresh import add_seven_day_means,build_power_trends
from check_power_profile import fixtures

class Checks(unittest.TestCase):
    def daily(self):
        return [{'date':(dt.date(2026,12,8)+dt.timedelta(days=i)).isoformat(),'price_gbp_mwh':i+1.,'demand_mw':(i+1)*1000.} for i in range(14)]
    def test_exact_trailing_mean_and_lead_in(self):
        rows=self.daily();r=add_seven_day_means(rows)
        self.assertTrue(all(x['price_gbp_mwh_ma7'] is None for x in r[:6]))
        self.assertEqual(r[6]['price_gbp_mwh_ma7'],4.)
        self.assertEqual(r[-1]['price_gbp_mwh_ma7'],11.)
        self.assertEqual(r[-1]['demand_mw_ma7'],11000.)
        self.assertNotIn('price_gbp_mwh_ma7',rows[0])
    def test_missing_price_does_not_hide_valid_demand(self):
        rows=self.daily();rows[9]['price_gbp_mwh']=None;r=add_seven_day_means(rows)
        self.assertIsNone(r[-1]['price_gbp_mwh_ma7']);self.assertEqual(r[-1]['demand_mw_ma7'],11000.)
        self.assertIsNotNone(r[8]['price_gbp_mwh_ma7'])
    def test_no_skip_over_missing_calendar_day(self):
        rows=self.daily();rows.pop(5);r=add_seven_day_means(rows)
        self.assertIsNone(r[6]['price_gbp_mwh_ma7']);self.assertIsNotNone(r[-1]['price_gbp_mwh_ma7'])
    def test_complete_daily_means_on_dst_have_equal_day_weight(self):
        end=dt.date(2026,4,4);prices={};demand=[]
        for i in range(14):
            day=(end-dt.timedelta(days=13-i)).isoformat();p,d=fixtures(day)
            for row in p:row['systemBuyPrice']=float(i+1)
            for row in d:row['demand']=(i+1)*1000
            prices[day]=p;demand.extend(d)
        r=build_power_trends(prices,demand,end.isoformat());self.assertEqual(r['points'][7]['expected_periods'],46)
        self.assertEqual(r['points'][-1]['price_gbp_mwh_ma7'],11.)
        self.assertEqual(r['points'][-1]['demand_mw_ma7'],11000.)
    def test_partial_demand_leaves_gap_not_partial_mean(self):
        end=dt.date(2026,12,21);prices={};demand=[]
        for i in range(14):
            day=(end-dt.timedelta(days=13-i)).isoformat();p,d=fixtures(day);prices[day]=p;demand.extend(d[:-1] if i==12 else d)
        r=build_power_trends(prices,demand,end.isoformat())
        self.assertIsNone(r['points'][-2]['demand_mw']);self.assertIsNone(r['points'][-1]['demand_mw_ma7'])
        self.assertIsNotNone(r['points'][-1]['price_gbp_mwh_ma7'])

if __name__=='__main__':unittest.main()
