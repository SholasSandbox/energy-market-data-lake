"""Offline contract checks for truthful half-hourly electricity profiles."""
import sys,copy,datetime as dt,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from energy_market.weekly_refresh import build_power_profile,expected_periods,settlement_bounds


def fixtures(day):
    start,_=settlement_bounds(day);prices=[];demand=[]
    for i in range(1,expected_periods(day)+1):
        shared={'settlementDate':day,'settlementPeriod':i,'startTime':(start+dt.timedelta(minutes=30*(i-1))).isoformat().replace('+00:00','Z')}
        prices.append({**shared,'systemBuyPrice':i-20.,'systemSellPrice':i-22.})
        demand.append({**shared,'dataset':'ITSDO','demand':30000+i})
    return prices,demand

class Checks(unittest.TestCase):
    def test_aligned_sorted_series_and_negative_prices(self):
        p,d=fixtures('2026-12-21');r=build_power_profile(list(reversed(p)),list(reversed(d)),'2026-12-21')
        self.assertEqual(len(r['points']),48);self.assertEqual(r['points'][0]['demand_mw'],30001)
        self.assertEqual(r['points'][0]['buy_price_gbp_mwh'],-19)
        self.assertEqual(r['commodity'],'electricity');self.assertIn('not traded',r['demand_definition'])
    def test_dst_preserves_46_and_50_periods(self):
        for day,count in [('2026-03-29',46),('2026-10-25',50)]:
            r=build_power_profile(*fixtures(day),day);self.assertEqual(len(r['points']),count)
            self.assertEqual(len({p['start_utc'] for p in r['points']}),count)
    def test_duplicate_or_missing_prices_rejected(self):
        p,d=fixtures('2026-12-21')
        for bad in [p[:-1],p[:-1]+[p[0]]]:
            with self.assertRaises(ValueError):build_power_profile(bad,d,'2026-12-21')
    def test_timestamp_misalignment_rejected(self):
        p,d=fixtures('2026-12-21');p[0]['startTime']=p[1]['startTime']
        with self.assertRaisesRegex(ValueError,'timestamp'):build_power_profile(p,d,'2026-12-21')
    def test_nonfinite_bool_and_missing_prices_rejected(self):
        for value in [float('nan'),float('inf'),True,None]:
            p,d=fixtures('2026-12-21');p[0]['systemSellPrice']=value
            with self.assertRaises(ValueError):build_power_profile(p,d,'2026-12-21')
    def test_partial_or_wrong_demand_never_interpolated(self):
        p,d=fixtures('2026-12-21');wrong=copy.deepcopy(d);wrong[0]['dataset']='ATL'
        for bad in [None,d[:-1],wrong]:
            r=build_power_profile(p,bad,'2026-12-21');self.assertEqual(r['demand_periods'],0)
            self.assertTrue(all(x['demand_mw'] is None for x in r['points']))

if __name__=='__main__':unittest.main()
