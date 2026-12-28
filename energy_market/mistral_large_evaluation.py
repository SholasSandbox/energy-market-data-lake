"""Bounded EU Large 4 synthetic evaluation; no production routing or fallback."""
import datetime as dt
from decimal import Decimal
import hashlib
import http.client
import json
import os
from pathlib import Path
import time
from energy_market.mistral_api import prepare_mistral_request
from energy_market.retirement_candidates import CandidateError, CandidateResult, _result, serialize_request
from energy_market.retirement_first_call import FIXTURES, write_private

MODEL = 'mistral-large-4-0'
HOST = 'api.eu.mistral.ai'
RATE_IN, RATE_OUT = Decimal('.77'), Decimal('2.31')
RESERVE = (12000 * RATE_IN + 1600 * RATE_OUT) / Decimal(1000000)
DIRECTORY = Path('/private/tmp/mistral-large4-eu-evaluation-20261222')

def inventory():
    raw = (FIXTURES / 'manifest.json').read_bytes()
    manifest = json.loads(raw)
    instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
    slots, blocked = [], []
    for entry in manifest['cases']:
        content = (FIXTURES / entry['file']).read_bytes()
        if hashlib.sha256(content).hexdigest() != entry['sha256']:
            raise CandidateError('fixture_changed')
        bundle = json.loads(content)['bundle']
        try:
            params = prepare_mistral_request(bundle, as_of=instant).parameters()
        except CandidateError as error:
            if error.code != entry['expected_outcome']: raise
            blocked.append([entry['file'], error.code]); continue
        if entry['expected_outcome'] != 'eligible': raise CandidateError('fixture_gate')
        params['model'] = MODEL
        request = serialize_request(MODEL, params)
        # Full serialized body byte screen; not a verified hosted token count.
        if len(request.body) > 12000: raise CandidateError('request_byte_screen')
        for rep in (1, 2): slots.append((entry, rep, bundle, request))
    if len(slots) != 20 or len(blocked) != 2: raise CandidateError('inventory')
    return hashlib.sha256(raw).hexdigest(), slots, blocked

def proposal():
    digest, slots, blocked = inventory()
    prior = json.loads(Path('docs/evidence/mistral-migration-screen-20261222.json').read_text())
    retained = Decimal(prior['reservation_retained_usd'])
    total = retained + RESERVE * len(slots)
    if total > Decimal('.50'): raise CandidateError('budget')
    return {'model':MODEL, 'host':HOST, 'authorization':'owner-evaluate-large4-eu-20261222',
            'price_date':'2026-12-22','rates':['.77','2.31'],
            'fixture_manifest_sha256':digest, 'blocked':blocked,
            'accounting':'full_request_byte_screen_and_returned_usage; not exact tokenizer counts',
            'prior_retained_usd':str(retained),'reserve_per_call_usd':str(RESERVE),
            'total_reserved_ceiling_usd':str(total),
            'slots':[{'case':e['file'],'case_sha256':e['sha256'],'repetition':rep,
                      'request_sha256':req.sha256,'serialized_bytes':len(req.body)}
                     for e,rep,b,req in slots]}

def initialize():
    packet = proposal()
    DIRECTORY.mkdir(mode=0o700,exist_ok=False)
    write_private(DIRECTORY / 'proposal.json', packet)
    write_private(DIRECTORY / 'state.json', {'attempts':0,'halted':False})
    return packet

def transport(body, key):
    connection = http.client.HTTPSConnection(HOST,timeout=5)
    try:
        connection.connect(); connection.sock.settimeout(55)
        connection.request('POST','/v1/chat/completions',body=body,headers={
            'Authorization':'Bearer '+key,'Content-Type':'application/json'})
        response = connection.getresponse()
        if response.status != 200: raise CandidateError('http_'+str(response.status))
        raw = response.read(262145)
        if len(raw)>262144: raise CandidateError('response_size')
        return raw
    finally: connection.close()

def final_text(content):
    """Accept documented text chunks, discard reasoning without storing it."""
    if isinstance(content, str):
        return content
    if not isinstance(content, list) or not content:
        raise CandidateError('content')
    text = []
    for chunk in content:
        if not isinstance(chunk, dict): raise CandidateError('content')
        if chunk.get('type') == 'thinking':
            continue
        if chunk.get('type') != 'text' or not isinstance(chunk.get('text'), str):
            raise CandidateError('content')
        text.append(chunk['text'])
    if not text: raise CandidateError('missing_final_answer')
    return ''.join(text)


def parse_response(response, bundle, started):
    if response.get('model') not in {MODEL,'mistral-large-4'}:
        raise CandidateError('response_model')
    if len(response.get('choices',[]))!=1: raise CandidateError('choices')
    choice=response['choices'][0]
    if choice.get('finish_reason')!='stop' or choice['message'].get('refusal'):
        raise CandidateError('finish_reason')
    return _result(final_text(choice['message']['content']),bundle,MODEL,'stop',response['usage'],
                   'prompt_tokens','completion_tokens',started)


def response_metadata(response):
    """Allowlisted receipt; no provider content, reasoning or arbitrary errors."""
    choices = response.get('choices', [])
    choice = choices[0] if isinstance(choices,list) and len(choices)==1 else {}
    content = choice.get('message',{}).get('content')
    finish = choice.get('finish_reason')
    allowed_finish = {'stop','length','model_length','tool_calls','error','content_filter'}
    usage = response.get('usage', {})
    return {'finish_reason':finish if finish in allowed_finish else 'unknown',
            'content_shape':'string' if isinstance(content,str) else 'chunks' if isinstance(content,list) else 'other',
            'usage':{k:v for k,v in usage.items() if k in
                     {'prompt_tokens','completion_tokens','total_tokens'} and type(v) is int and v>=0}}


def private_receipt_path(kind):
    # One receipt per attempt; no overwriting prior evidence or second-call collision.
    state = json.loads((DIRECTORY / 'state.json').read_text())
    attempt = state.get('attempts')
    if type(attempt) is not int or not 1 <= attempt <= 20:
        raise CandidateError('receipt_identity')
    return DIRECTORY / f'{kind}-{attempt:02}.private.json'


def _operation(bundle, request, key):
    started=time.monotonic()
    response=json.loads(transport(request.body,key))
    # Capture usage before finish/schema checks can reject an otherwise billed response.
    write_private(private_receipt_path('response-metadata'), response_metadata(response))
    return parse_response(response,bundle,started)

def operation(bundle, request, key):
    """Persist only an allowlisted diagnostic before the supervisor sanitizes it."""
    import re
    try:
        return _operation(bundle, request, key)
    except BaseException as error:
        code = error.code if isinstance(error, CandidateError) else 'transport_or_parse'
        if not re.fullmatch(r'[a-z_0-9]{1,64}', code): code = 'rejected'
        write_private(private_receipt_path('diagnostic'), {'code':code,'retry':False})
        raise CandidateError(code) from None

def run_one(key):
    import fcntl
    from functools import partial
    from dataclasses import asdict
    from energy_market.retirement_deadline import within_deadline
    if DIRECTORY.is_symlink() or DIRECTORY.stat().st_mode & 0o077: raise CandidateError('private_directory')
    lock=os.open(DIRECTORY/'run.lock',os.O_CREAT|os.O_RDWR,0o600)
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if json.loads((DIRECTORY/'proposal.json').read_text()) != proposal(): raise CandidateError('proposal_changed')
        if dt.date.today()!=dt.date(2026,12,22):raise CandidateError('price_expired')
        state=json.loads((DIRECTORY/'state.json').read_text()); index=state['attempts']
        if state['halted'] or index>=20: raise CandidateError('halted_or_complete')
        if index:
            review=json.loads((DIRECTORY/f'review-{index:02}.json').read_text())
            previous=json.loads((DIRECTORY/f'output-{index:02}.json').read_text())
            if review.get('gate')!='passed' or review.get('request_sha256')!=previous['request_sha256']:
                raise CandidateError('manual_review_required')
        e,rep,bundle,request=inventory()[1][index]
        write_private(DIRECTORY/f'reservation-{index+1:02}.json',
                      {'attempt':index+1,'request_sha256':request.sha256,
                       'reserved_usd':str(RESERVE),'case':e['file'],'repetition':rep})
        # Persist halt before network: crash/timeout cannot silently redispatch.
        def state_write(value):
            temp=DIRECTORY/'state-next.json'
            fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600)
            with os.fdopen(fd,'w') as out:json.dump(value,out);out.flush();os.fsync(out.fileno())
            os.replace(temp,DIRECTORY/'state.json')
        state_write({'attempts':index+1,'halted':True})
        try:
            result=within_deadline(partial(operation,bundle,request,key))
            cost=(result.input_tokens*RATE_IN+result.output_tokens*RATE_OUT)/Decimal(1000000)
            capture={'attempt':index+1,'case':e['file'],'repetition':rep,
                     'request_sha256':request.sha256,'result':asdict(result),'usage_cost_usd':str(cost)}
            write_private(DIRECTORY/f'output-{index+1:02}.json',capture)
            state_write({'attempts':index+1,'halted':False})
            return capture
        except BaseException:
            write_private(DIRECTORY/f'failure-{index+1:02}.json',{'outcome':'failed_unknown_or_rejected','retry':False})
            raise
    finally:os.close(lock)

FOLLOWUP_DIRECTORY = Path('/private/tmp/mistral-large4-eu-low-diagnostic-20261222')


def low_diagnostic_request():
    entry, repetition, bundle, original = inventory()[1][0]
    params = original.parameters()
    params['reasoning_effort'] = 'low'
    request = serialize_request(MODEL, params)
    diagnosis = json.loads(Path('docs/evidence/mistral-large4-eu-diagnosis-20261222.json').read_text())
    approved = diagnosis['proposed_followup']
    if (original.sha256 != approved['original_request_sha256'] or
            request.sha256 != approved['proposed_request_sha256'] or
            len(request.body) > 12000):
        raise CandidateError('diagnostic_request_changed')
    return bundle, request


def low_diagnostic_operation(bundle, request, key, directory):
    """One diagnostic; retain usage before rejecting output, never reasoning text."""
    import re
    started = time.monotonic()
    try:
        response = json.loads(transport(request.body, key))
        write_private(directory / 'response-metadata.private.json', response_metadata(response))
        return parse_response(response, bundle, started)
    except BaseException as error:
        code = error.code if isinstance(error, CandidateError) else 'transport_or_parse'
        if not re.fullmatch(r'[a-z_0-9]{1,64}', code):
            code = 'rejected'
        write_private(directory / 'diagnostic.private.json', {'code': code, 'retry': False})
        raise CandidateError(code) from None


def run_low_diagnostic(key):
    """Explicitly authorized linked follow-up; never resumes the halted screen."""
    import fcntl
    from dataclasses import asdict
    from functools import partial
    from energy_market.retirement_deadline import within_deadline
    bundle, request = low_diagnostic_request()
    if dt.date.today() != dt.date(2026, 12, 22):
        raise CandidateError('price_expired')
    if DIRECTORY.is_symlink() or DIRECTORY.stat().st_mode & 0o077:
        raise CandidateError('private_directory')
    lock = os.open(DIRECTORY / 'run.lock', os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = json.loads((DIRECTORY / 'state.json').read_text())
        if state != {'attempts': 1, 'halted': True}:
            raise CandidateError('predecessor_state')
        predecessor_files = ['proposal.json', 'state.json', 'reservation-01.json', 'failure-01.json']
        hashes = {name: hashlib.sha256((DIRECTORY / name).read_bytes()).hexdigest()
                  for name in predecessor_files}
        if Decimal('.029256') + RESERVE > Decimal('.50'):
            raise CandidateError('budget')
        # Exclusive predecessor claim prevents duplicate follow-ups under this authorization.
        write_private(DIRECTORY / 'low-followup-claim.private.json', {
            'authorization': 'owner-proceed-next-migration-step-20261222',
            'directory': str(FOLLOWUP_DIRECTORY), 'request_sha256': request.sha256})
        FOLLOWUP_DIRECTORY.mkdir(mode=0o700, exist_ok=False)
        write_private(FOLLOWUP_DIRECTORY / 'reservation.json', {
            'authorization': 'owner-proceed-next-migration-step-20261222',
            'host': HOST, 'model': MODEL, 'request_sha256': request.sha256,
            'predecessor_directory': str(DIRECTORY), 'predecessor_hashes': hashes,
            'prior_retained_usd': '.029256', 'reserved_usd': str(RESERVE),
            'combined_retained_usd': str(Decimal('.029256') + RESERVE),
            'accounting': 'estimated reservation; returned usage required; no refund',
            'max_calls': 1, 'reasoning_effort': 'low', 'max_tokens': 1600})
        try:
            result = within_deadline(partial(low_diagnostic_operation, bundle, request, key,
                                            FOLLOWUP_DIRECTORY))
            cost = (result.input_tokens * RATE_IN + result.output_tokens * RATE_OUT) / Decimal(1000000)
            capture = {'request_sha256': request.sha256, 'result': asdict(result),
                       'usage_cost_usd': str(cost), 'manual_semantic_review': 'pending'}
            write_private(FOLLOWUP_DIRECTORY / 'validated-output.private.json', capture)
            return capture
        except BaseException:
            write_private(FOLLOWUP_DIRECTORY / 'failure.json', {
                'outcome': 'failed_unknown_or_rejected', 'retry': False})
            raise
    finally:
        os.close(lock)
