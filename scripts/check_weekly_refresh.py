"""Offline weekly chain sequence, coverage and failure checks."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import datetime as dt
import io,json,unittest
from types import SimpleNamespace
from energy_market import weekly_refresh as w

class Checks(unittest.TestCase):
    def setUp(self):
        from unittest.mock import patch
        self.enterContext(patch.object(w, "BUCKET", "weekly-test-bucket"))
        self.trace=[];self.puts=[];self.day='2026-12-21';self.as_of=dt.datetime(2026,12,22,8,tzinfo=dt.UTC)
        self.raw_prices=[{'settlementDate':self.day,'settlementPeriod':i,'systemBuyPrice':-12.5} for i in range(1,49)]
        self.row={'n':'48','periods':'48','first_period':'1','last_period':'48','peak_demand_mw':'31000','buy_price':'-12.5','demand_count':'48','price_count':'48'}
    def clients(self,missing=False,job='SUCCEEDED',query='SUCCEEDED'):
        trace=self.trace
        class NotFound(Exception):pass
        def invoke(**kw):
            trace.append('ingest');return {'Payload':io.BytesIO(json.dumps({'status':'partial','s3_keys':[] if missing else [f'raw/source=elexon/dataset={d}/date={self.day}/payload.json' for d in ['atl','system_prices']],'warnings':['other source']}).encode())}
        def start(**kw):trace.append(('etl',kw['Timeout']));return {'JobRunId':'job1'}
        def getpartition(**kw):trace.append('partition');raise NotFound()
        glue=SimpleNamespace(start_job_run=start,get_job_run=lambda **kw:{'JobRun':{'JobRunState':job}},
            exceptions=SimpleNamespace(EntityNotFoundException=NotFound),get_partition=getpartition,
            get_table=lambda **kw:{'Table':{'StorageDescriptor':{'Columns':[]}}},
            create_partition=lambda **kw:trace.append('register'),batch_stop_job_run=lambda **kw:trace.append('stop_etl'))
        def startquery(**kw):trace.append('query');return {'QueryExecutionId':'q1'}
        rows=[{'Data':[{'VarCharValue':k} for k in self.row]}, {'Data':[{'VarCharValue':v} for v in self.row.values()]}]
        athena=SimpleNamespace(start_query_execution=startquery,get_query_execution=lambda **kw:{'QueryExecution':{'Status':{'State':query}}},get_query_results=lambda **kw:{'ResultSet':{'Rows':rows}},stop_query_execution=lambda **kw:trace.append('stop_query'))
        def put(**kw):trace.append('write');self.puts.append(kw)
        s3=SimpleNamespace(get_object=lambda **kw:{'VersionId':'raw-price-v1','Body':io.BytesIO(json.dumps({'data':self.raw_prices}).encode())},list_objects_v2=lambda **kw:{'Contents':[{'Key':kw['Prefix']+'part.parquet'}]},put_object=put)
        return s3,SimpleNamespace(invoke=invoke),glue,athena
    def test_complete_chain_and_private_input_only(self):
        result=w.refresh(*self.clients(),as_of=self.as_of,sleep=lambda n:None,demand_fetch=None)
        self.assertEqual(self.trace,['ingest',('etl',5),'partition','register','query','write'])
        self.assertEqual(result['date'],self.day)
        self.assertEqual(self.puts[0]['Key'],w.INPUT_KEY);self.assertEqual(len(self.puts),1)
    def test_missing_raw_stops_before_etl(self):
        with self.assertRaisesRegex(ValueError,'raw inputs'):w.refresh(*self.clients(missing=True),as_of=self.as_of,demand_fetch=None)
        self.assertEqual(self.trace,['ingest'])
    def test_etl_failure_stops_before_query(self):
        with self.assertRaisesRegex(ValueError,'ETL failed'):w.refresh(*self.clients(job='FAILED'),as_of=self.as_of,demand_fetch=None)
        self.assertNotIn('query',self.trace);self.assertFalse(self.puts)
    def test_partial_coverage_never_writes(self):
        self.row.update(n='27',periods='27',demand_count='27',price_count='27',first_period='3',last_period='45')
        self.raw_prices.pop()
        with self.assertRaisesRegex(ValueError,'raw price periods'):w.refresh(*self.clients(),as_of=self.as_of,demand_fetch=None)
        self.assertFalse(self.puts)
    def test_complete_raw_prices_only_when_demand_partial(self):
        self.row.update(n='27',periods='27',demand_count='27',price_count='27',first_period='3',last_period='45')
        w.refresh(*self.clients(),as_of=self.as_of,demand_fetch=None)
        payload=json.loads(self.puts[0]['Body'])
        self.assertIsNone(payload['energy_input']['records'][0]['demand_mw'])
        self.assertEqual(payload['energy_input']['records'][0]['system_buy_price_gbp_mwh'],-12.5)
        self.assertEqual(payload['metadata']['coverage']['price_periods'],48)
        self.assertEqual(payload['metadata']['coverage']['curated_demand_periods'],27)

    def test_public_metadata_states_coverage_and_uncalibrated_score(self):
        payload={'metadata':{},'summary_cards':[{'label':'Power Price'},{'label':'Power Demand'}],
                 'data_quality':{'checks':[]}}
        coverage={'expected_periods':48,'price_periods':48,'curated_demand_periods':27,
                  'source_date':self.day,'limitation':'Demand unavailable.'}
        result=w.apply_weekly_snapshot_metadata(payload,coverage)
        self.assertIn('27/48',result['metadata']['data_freshness'])
        self.assertEqual(result['data_quality']['status'],'watch')
        self.assertIn('uncalibrated',result['data_quality']['checks'][1]['detail'])
        self.assertEqual(payload['metadata'],{})

    def itsdo(self,day='2026-12-21'):
        start,end=w.settlement_bounds(day)
        return {'data':[{'dataset':'ITSDO','settlementDate':day,'settlementPeriod':i,
            'startTime':(start+dt.timedelta(minutes=30*(i-1))).isoformat(),
            'demand':10000+i} for i in range(1,w.expected_periods(day)+1)]}
    def test_complete_itsdo_peak_and_provenance_are_separate_from_atl(self):
        payload=w.price_only_input(self.clients()[0],self.day,{'demand_count':'27'})
        result=w.add_transmission_demand(payload,self.clients()[0],self.day,self.itsdo())
        self.assertEqual(result['energy_input']['records'][0]['demand_mw'],10048)
        self.assertEqual(result['metadata']['coverage']['demand_dataset'],'ITSDO')
        self.assertEqual(result['metadata']['coverage']['curated_demand_periods'],27)
        self.assertIn('dataset=validated_energy/',result['energy_input']['records'][0]['source_reference'])
        report=json.loads(self.puts[-1]['Body'])
        self.assertIn('/dataset=itsdo/',report['sources']['demand'])
        self.assertIn('/dataset=system_prices/',report['sources']['price'])
        self.assertEqual(report['sources']['price_version_id'], 'raw-price-v1')
        self.assertNotIn('raw-price-v1', json.dumps(result['metadata']['coverage']))
        self.assertNotIn('raw-price-v1', json.dumps(result['energy_input']))

    def test_unversioned_price_object_is_not_canonical_evidence(self):
        s3 = self.clients()[0]
        s3.get_object = lambda **kw: {'VersionId': 'null'}
        with self.assertRaisesRegex(ValueError, 'price version'):
            w.price_only_input(s3, self.day, {'demand_count': '27'})

    def test_missing_duplicate_wrong_dataset_or_bad_timestamp_rejected(self):
        import copy
        good=self.itsdo()
        examples=[]
        missing=copy.deepcopy(good);missing['data'].pop();examples.append(missing)
        duplicate=copy.deepcopy(good);duplicate['data'][-1]=duplicate['data'][0];examples.append(duplicate)
        wrong=copy.deepcopy(good);wrong['data'][0]['dataset']='ATL';examples.append(wrong)
        bad=copy.deepcopy(good);bad['data'][0]['startTime']='2026-12-21T00:30:00Z';examples.append(bad)
        for raw in examples:
            with self.assertRaises(w.DemandCoverageError):w.validated_itsdo(raw,self.day)
    def test_itsdo_dst_days_and_fallback_without_network(self):
        for day in ['2026-03-29','2026-10-25']:
            peak,count=w.validated_itsdo(self.itsdo(day),day)
            self.assertEqual(count,w.expected_periods(day))
        def incomplete(day):return {'data':[]}
        result=w.refresh(*self.clients(),as_of=self.as_of,demand_fetch=incomplete)
        payload=json.loads(self.puts[-1]['Body'])
        self.assertIsNone(payload['energy_input']['records'][0]['demand_mw'])
        self.assertEqual(result['coverage']['itsdo_status'],'unavailable_or_incomplete')

    def test_dst_settlement_counts(self):
        self.assertEqual(w.expected_periods('2026-03-29'),46)
        self.assertEqual(w.expected_periods('2026-10-25'),50)
        self.assertEqual(w.expected_periods(self.day),48)
    def test_negative_price_preserved(self):
        payload=w.dashboard_from_row(self.row,self.day)
        from energy_market.news_ai import build_energy_input
        record=build_energy_input(payload)['records'][0]
        self.assertEqual(record['system_buy_price_gbp_mwh'],-12.5)
        self.assertEqual(record['date'],self.day)
    def test_query_timeout_cancels(self):
        clients=self.clients(query='RUNNING');ticks=iter([0,61])
        with self.assertRaises(TimeoutError):w.export_input(clients[3],clients[0],self.day,clock=lambda:next(ticks),sleep=lambda n:None,demand_fetch=None)
        self.assertIn('stop_query',self.trace);self.assertFalse(self.puts)

if __name__=='__main__':unittest.main()
