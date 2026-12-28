"""Offline integration checks; synthetic fixture, fake secrets/provider, no network."""
import sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT));sys.path.insert(0,str(ROOT/'scripts'))
import copy
import datetime as dt
import json
import socket
import unittest
from unittest.mock import patch
from energy_market import mistral_small_runtime as r
from energy_market import mistral_small_corrected_screen as evaluated
from energy_market.retirement_candidates import CandidateError
from energy_market.ai_orchestration import artifact_key,write_s3_json,failed_payload_key
from check_phase17a_managed_ai_adapter import MemoryS3,load_handler_module

def process_fake_transport(body,key):
    fixture=json.loads((ROOT/'tests/fixtures/model_retirement/case-01.json').read_text())
    return json.dumps({'model':r.MODEL,'choices':[{'finish_reason':'stop','message':{
        'content':json.dumps(fixture['expected_output'])}}],
        'usage':{'prompt_tokens':1800,'completion_tokens':450}}).encode()

ARN='arn:aws:secretsmanager:eu-west-2:123456789012:secret:energy-market/mistral-small4-eu-AbCd12'
class Secret:
    def __init__(self):self.calls=[]
    def get_secret_value(self,**kw):
        self.calls.append(kw);return {'SecretString':json.dumps({'api_key':'synthetic_key_123456789'})}

class Checks(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict('os.environ', {'DATA_BUCKET': 'energy-market-lake-123456789012-20260101'}))
        p=patch.object(socket.socket,'connect',side_effect=AssertionError('network forbidden'));p.start();self.addCleanup(p.stop)
        fixture=json.loads((ROOT/'tests/fixtures/model_retirement/case-01.json').read_text())
        self.bundle=fixture['bundle'];self.payload=fixture['expected_output'];self.secret=Secret()
        self.instant=dt.datetime(2026,11,1,8,tzinfo=dt.UTC);self.calls=[]
    def transport(self,body,key):
        self.calls.append(json.loads(body))
        return json.dumps({'model':r.MODEL,'choices':[{'finish_reason':'stop','message':{'content':json.dumps(self.payload)}}],
            'usage':{'prompt_tokens':1800,'completion_tokens':450}}).encode()
    def invoke(self,bundle=None,**kw):
        return r.invoke_runtime(bundle or self.bundle,secret_client=self.secret,secret_arn=kw.get('arn',ARN),
            as_of=self.instant,transport=self.transport,supervise=lambda op:op())
    def test_request_matches_all_twenty_evaluated_requests(self):
        for entry,rep,bundle,expected in evaluated.slots():
            self.assertEqual(r.prepare_request(bundle,as_of=self.instant),expected)
    def test_roundtrip_scoped_secret_and_fixed_request(self):
        result,selection=self.invoke()
        self.assertEqual(result.payload,self.payload);self.assertEqual(self.secret.calls,[{'SecretId':ARN}])
        self.assertEqual(self.calls[0]['model'],r.MODEL);self.assertEqual(self.calls[0]['reasoning_effort'],'none')
    def test_stale_source_fails_before_secret_or_provider(self):
        self.bundle['energy_input']['records'][0]['date']='2026-10-12'
        with self.assertRaisesRegex(CandidateError,'stale_source_date'):self.invoke()
        self.assertEqual(self.calls,[]);self.assertEqual(self.secret.calls,[])
    def test_other_account_or_missing_trusted_bucket_rejected(self):
        with self.assertRaisesRegex(CandidateError, 'secret_reference'):
            self.invoke(arn=ARN.replace('123456789012', '012345678901'))
        with patch.dict('os.environ', {'DATA_BUCKET': ''}), self.assertRaisesRegex(CandidateError, 'secret_reference'):
            self.invoke()
        self.assertFalse(self.secret.calls)

    def test_bad_secret_arn_rejected(self):
        with self.assertRaisesRegex(CandidateError,'secret_reference'):self.invoke(arn=ARN.replace('eu-west-2','us-east-1'))
        self.assertEqual(self.secret.calls,[])
    def test_invented_window_and_wrong_units_rejected(self):
        self.payload['insights'][0]['time_window']['end']='2026-11-01T07:30:00Z'
        with self.assertRaisesRegex(CandidateError,'unsupported_time_window'):self.invoke()
        self.payload['insights'][0]['time_window']['end']='2026-11-01T07:00:00Z'
        self.payload['insights'][0]['summary']='Price £85.25/GWh.'
        with self.assertRaisesRegex(CandidateError,'price_unit'):self.invoke()
    def test_daily_mean_cannot_be_labelled_settlement_observation(self):
        self.bundle['energy_input']['records'][0]['dataset']='electricity_daily_mean_system_buy_price'
        with self.assertRaisesRegex(CandidateError,'aggregation_semantics'):self.invoke()
        self.payload['insights'][0]['summary']='Daily mean system buy price for 2026-11-01 is85.25 GBP/MWh, with daily peak demand 25000 MW.'
        result,selection=self.invoke()
        self.assertEqual(result.payload,self.payload)
        self.assertIn('Aggregation semantics:',self.calls[-1]['messages'][0]['content'])

    def test_complete_daily_demand_is_peak_not_instantaneous(self):
        self.bundle['energy_input']['records'][0]['dataset']='electricity_daily_peak_demand_and_mean_system_buy_price'
        self.payload['insights'][0]['summary']='Daily mean price for2026-11-01 is85.25 GBP/MWh and demand25000 MW.'
        with self.assertRaisesRegex(CandidateError,'demand_aggregation_semantics'):self.invoke()
        self.payload['insights'][0]['summary']='Daily mean price for2026-11-01 is85.25 GBP/MWh and daily peak demand 25000 MW.'
        self.invoke()
        self.assertIn('DAILY PEAK',self.calls[-1]['messages'][0]['content'])

    def test_itsdo_must_be_labelled_transmission_not_generic_demand(self):
        self.bundle['energy_input']['records'][0]['dataset']='electricity_daily_peak_transmission_demand_itsdo_and_mean_system_buy_price'
        self.payload['insights'][0]['summary']='Daily mean price for2026-11-01 is85.25 GBP/MWh and daily peak demand 25000 MW.'
        with self.assertRaisesRegex(CandidateError,'demand_definition'):self.invoke()
        self.payload['insights'][0]['summary']='Daily mean price for2026-11-01 is85.25 GBP/MWh and daily peak transmission demand (ITSDO) is25000 MW.'
        self.invoke()
        self.assertIn('not ATL',self.calls[-1]['messages'][0]['content'])

    def test_selection_does_not_mutate_or_truncate(self):
        template=self.bundle['news_summary']['articles'][0]
        self.bundle['news_summary']['articles']=[dict(template,title=f'Fixture {i}',url=f'https://example.org/{i}') for i in range(18)]
        original=copy.deepcopy(self.bundle);selected,request,selection=r.select_bundle(self.bundle,as_of=self.instant)
        self.assertEqual(self.bundle,original);self.assertLessEqual(selection['model_articles'],6)
        self.assertTrue(all(a in original['news_summary']['articles'] for a in selected['news_summary']['articles']))
    def test_oversized_latest_article_skipped_whole_without_truncation(self):
        template=self.bundle['news_summary']['articles'][0]
        huge=dict(template,title='Oversized latest article',url='https://example.org/huge',
                  summary='Long synthetic context. '*2000,published_at='2026-11-01T07:30:00Z')
        self.bundle['news_summary']['articles']=[huge,copy.deepcopy(template)]
        before=copy.deepcopy(self.bundle)
        selected,request,selection=r.select_bundle(self.bundle,as_of=self.instant)
        self.assertEqual(self.bundle,before)
        self.assertEqual(selection['oversized_articles_skipped'],1)
        self.assertEqual(selected['news_summary']['articles'],[template])
        self.assertLessEqual(len(request.body),12000)

    def test_real_process_supervisor_with_fake_transport(self):
        result,selection=r.invoke_runtime(self.bundle,secret_client=self.secret,secret_arn=ARN,
            as_of=self.instant,transport=process_fake_transport)
        self.assertEqual(result.payload,self.payload)
    def test_truncation_and_foreign_reference_rejected(self):
        response={'model':r.MODEL,'choices':[{'finish_reason':'length','message':{'content':'{}'}}],
                  'usage':{'prompt_tokens':1800,'completion_tokens':4096}}
        request=r.prepare_request(self.bundle,as_of=self.instant)
        with self.assertRaisesRegex(CandidateError,'finish_reason'):
            r.invoke_prepared(self.bundle,request,'fake',lambda body,key:json.dumps(response).encode())
        self.payload['insights'][0]['energy_references'][0]['reference']='https://foreign.example/'
        with self.assertRaisesRegex(CandidateError,'energy_reference'):self.invoke()
    def test_secret_error_is_sanitized(self):
        with patch.object(self.secret,'get_secret_value',side_effect=ValueError('synthetic_sensitive_value')):
            with self.assertRaises(CandidateError) as caught:self.invoke()
        self.assertNotIn('synthetic_sensitive_value',str(caught.exception))
        self.assertEqual(self.calls,[])
    def test_https_never_redirects_or_reads_error_body(self):
        with patch.object(r.http.client,'HTTPSConnection') as factory:
            client=factory.return_value;client.getresponse.return_value.status=302
            with self.assertRaisesRegex(CandidateError,'provider_http_302'):r.eu_transport(b'{}','fake')
            factory.assert_called_once_with('api.eu.mistral.ai',timeout=5)
            client.getresponse.return_value.read.assert_not_called()
            client.close.assert_called_once()

    def handler_state(self):
        handler=load_handler_module();s3=MemoryS3();run='ai-insight-20261101T080000Z-12345678'
        key=artifact_key('ai_input_bundle',run);write_s3_json(s3,'lake-test',key,self.bundle)
        event={'action':'MergeAiInsightManaged','run_id':run,'lake_bucket':'lake-test',
            'dashboard_bucket':'dashboard-test','artifacts':{'ai_input_bundle':key}}
        return handler,s3,event
    def test_handler_private_merge_and_override_quarantine(self):
        handler,s3,event=self.handler_state();instant=self.instant
        class Clock(dt.datetime):
            @classmethod
            def now(cls,tz=None):return instant
        original=r.invoke_runtime
        def runtime(bundle,**kw):return original(bundle,**kw,transport=self.transport,supervise=lambda op:op())
        with patch.dict('os.environ',{'AI_ORCHESTRATION_BACKEND':'mistral_eu','MISTRAL_MODEL_ID':r.MODEL,'MISTRAL_SECRET_ARN':ARN}),patch.object(handler,'_secrets_client',return_value=self.secret),patch.object(handler.dt,'datetime',Clock),patch.object(r,'invoke_runtime',side_effect=runtime):
            result=handler.handle_event(event,s3)
            self.assertEqual(result['summary']['ai_provider'],'mistral')
            self.assertFalse(any(bucket=='dashboard-test' for bucket,key in s3.objects))
            event['endpoint']='https://invalid.example';self.calls.clear()
            with self.assertRaisesRegex(CandidateError,'override'):handler.handle_event(event,s3)
            self.assertEqual(self.calls,[])
            self.assertIn(('lake-test',failed_payload_key('merge_ai_insight_managed',event['run_id'])),s3.objects)

if __name__=='__main__':unittest.main()
