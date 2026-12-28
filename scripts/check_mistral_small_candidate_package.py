"""Offline smoke checks in an extracted candidate ZIP, with no repository modules."""
import argparse
import importlib.util
import json
from pathlib import Path
import socket
import sys
import tempfile
from unittest.mock import patch
import zipfile

ROOT=Path(__file__).resolve().parents[1]

def process_transport(body,key):
    fixture=json.loads((ROOT/'tests/fixtures/model_retirement/case-01.json').read_text())
    return json.dumps({'model':'mistral-small-2603','choices':[{'finish_reason':'stop','message':{
        'content':json.dumps(fixture['expected_output'])}}],
        'usage':{'prompt_tokens':1845,'completion_tokens':450}}).encode()


def process_rejected_transport(body,key):
    return json.dumps({'model':'mistral-small-2603','choices':[{'finish_reason':'length',
        'message':{'content':'{}'}}],'usage':{'prompt_tokens':1845,'completion_tokens':4096}}).encode()


def process_slow_transport(body,key):
    import time
    time.sleep(2)
    return process_transport(body,key)


def check(candidate,full_linux=False):
    with patch.dict('os.environ', {'DATA_BUCKET':'energy-market-lake-123456789012-20260101'}), tempfile.TemporaryDirectory(prefix='small4-package-') as directory:
        target=Path(directory)
        # Existing Linux native wheels cannot execute on macOS. Test packaged
        # application sources against host test dependencies; record this limit.
        with zipfile.ZipFile(candidate) as archive:
            for name in archive.namelist():
                if full_linux or name=='news_ai_orchestration.py' or name.startswith(('energy_market/','schemas/')):
                    archive.extract(name,target)
        if full_linux:
            import platform
            assert sys.version_info[:2]==(3,11) and platform.system()=='Linux' and platform.machine()=='x86_64'
        sys.path.insert(0,str(target))
        from energy_market import mistral_small_runtime as runtime
        from energy_market.ai_orchestration import artifact_key,failed_payload_key
        assert str(runtime.__file__).startswith(str(target))
        spec=importlib.util.spec_from_file_location('packaged_handler',target/'news_ai_orchestration.py')
        handler=importlib.util.module_from_spec(spec);spec.loader.exec_module(handler)
        assert '_merge_ai_insight_nova' not in vars(handler)
        import datetime as dt
        instant=dt.datetime(2026,11,1,8,tzinfo=dt.UTC)
        for i in range(1,11):
            fixture=json.loads((ROOT/f'tests/fixtures/model_retirement/case-{i:02}.json').read_text())
            expected=json.loads((ROOT/'docs/evidence/mistral-small4-corrected-screen-20261222.json').read_text())['rows'][(i-1)*2]['request_sha256']
            assert runtime.prepare_request(fixture['bundle'],as_of=instant).sha256==expected
        fixture=json.loads((ROOT/'tests/fixtures/model_retirement/case-01.json').read_text())
        payload=fixture['expected_output'];bundle=fixture['bundle'];objects={}
        import io
        class S3:
            def get_object(self,**kw):return {'Body':io.BytesIO(objects[(kw['Bucket'],kw['Key'])])}
            def put_object(self,**kw):objects[(kw['Bucket'],kw['Key'])]=kw['Body']
        class Secret:
            def get_secret_value(self,**kw):return {'SecretString':json.dumps({'api_key':'synthetic_key_123456789'})}
        def transport(body,key):return json.dumps({'model':runtime.MODEL,'choices':[{'finish_reason':'stop','message':{'content':json.dumps(payload)}}], 'usage':{'prompt_tokens':1845,'completion_tokens':450}}).encode()
        original=runtime.invoke_runtime
        def invoke(bundle,**kw):return original(bundle,**kw,transport=transport,supervise=lambda op:op())
        class Clock(dt.datetime):
            @classmethod
            def now(cls,tz=None):return instant
        run='ai-insight-20261101T080000Z-12345678';key=artifact_key('ai_input_bundle',run)
        objects[('lake-test',key)]=json.dumps(bundle).encode()
        event={'action':'MergeAiInsightManaged','run_id':run,'lake_bucket':'lake-test','dashboard_bucket':'dashboard-test','artifacts':{'ai_input_bundle':key}}
        with patch.object(socket.socket,'connect',side_effect=AssertionError('network forbidden')),patch.dict('os.environ',{'AI_ORCHESTRATION_BACKEND':'mistral_eu','MISTRAL_MODEL_ID':runtime.MODEL,'MISTRAL_SECRET_ARN':'arn:aws:secretsmanager:eu-west-2:123456789012:secret:energy-market/mistral-small4-eu-AbCd12'}),patch.object(handler,'_secrets_client',return_value=Secret()),patch.object(handler.dt,'datetime',Clock),patch.object(runtime,'invoke_runtime',side_effect=invoke):
            result=handler.handle_event(event,S3());assert result['summary']['ai_backend']=='mistral_eu'
            assert ('lake-test',artifact_key('ai_insight',run)) in objects
            assert not any(bucket=='dashboard-test' for bucket,key in objects)
            event['endpoint']='https://invalid.example'
            try:handler.handle_event(event,S3())
            except Exception as error:assert 'override' in str(error)
            else:raise AssertionError('override accepted')
            assert ('lake-test',failed_payload_key('merge_ai_insight_managed',run)) in objects
        if full_linux:
            import rpds
            assert str(rpds.__file__).startswith(str(target))
            result,_=original(bundle,secret_client=Secret(),
                secret_arn='arn:aws:secretsmanager:eu-west-2:123456789012:secret:energy-market/mistral-small4-eu-AbCd12',
                as_of=instant,transport=process_transport)
            assert result.payload==payload
            from functools import partial
            from energy_market.retirement_deadline import within_deadline
            from energy_market.retirement_candidates import CandidateError
            request=runtime.prepare_request(bundle,as_of=instant)
            try:
                original(bundle,secret_client=Secret(),
                    secret_arn='arn:aws:secretsmanager:eu-west-2:123456789012:secret:energy-market/mistral-small4-eu-AbCd12',
                    as_of=instant,transport=process_rejected_transport)
            except CandidateError as error:assert error.code=='worker_failed'
            else:raise AssertionError('truncated subprocess result accepted')
            try:
                within_deadline(partial(runtime.invoke_prepared,bundle,request,
                    'synthetic_key_123456789',process_slow_transport),seconds=.3)
            except CandidateError as error:assert error.code=='deadline'
            else:raise AssertionError('deadline did not terminate slow process')
            print('Full Linux Python3.11 x86_64 ZIP passed: bundled native rpds,10 exact request hashes,private handler,override quarantine and real subprocess success/rejection/deadline supervision; fake provider only.')
        else:
            print('Packaged application code with host dependencies (not full Linux ZIP validation): 10 exact request hashes, private handler merge and override quarantine passed; no network.')

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('candidate');parser.add_argument('--full-linux',action='store_true');args=parser.parse_args();check(args.candidate,args.full_linux)
