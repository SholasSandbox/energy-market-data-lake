"""Owner-approved EU Small 4 non-reasoning screen; prior journals unchanged."""
from dataclasses import asdict
from decimal import Decimal
from functools import partial
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import time
from energy_market import mistral_large_evaluation as base
from energy_market.mistral_small_retest import prepare_for
from energy_market.retirement_candidates import CandidateError, CandidateResult, validate_candidate_text, serialize_request
from energy_market.retirement_deadline import within_deadline
from energy_market.retirement_first_call import write_private

DIRECTORY = Path('/private/tmp/mistral-small4-eu-corrected-screen-20261222')
PREDECESSOR = Path('/private/tmp/mistral-small4-eu-time-retest-20261222')
MODEL = 'mistral-small-2603'
RATE_IN, RATE_OUT = Decimal('.165'), Decimal('.66')
LIMIT = 4096
PRIOR = Decimal('.40224048')
RESERVE = (12000*RATE_IN + LIMIT*RATE_OUT)/Decimal(1000000)


def slots():
    result=[]
    for entry, rep, bundle, old in base.inventory()[1]:
        initial=old.parameters();initial.update(model=MODEL,max_tokens=LIMIT,reasoning_effort='none')
        _,request=prepare_for(bundle,serialize_request(MODEL,initial))
        params=request.parameters()
        params['messages'][0]['content']=(
            'Summary completeness: explicitly report each supplied non-null energy '
            'metric value with its original metric name or units. Preserve zero, '
            'negative signs and decimal precision. Do not omit the supplied demand '
            'or price values. Confidence is an uncalibrated model score, not measured '
            'accuracy; state this explicitly.\n'+params['messages'][0]['content'])
        request=serialize_request(MODEL,params)
        if len(request.body)>12000:raise CandidateError('request_byte_screen')
        result.append((entry,rep,bundle,request))
    return result


def proposal():
    plan=slots()
    if PRIOR+RESERVE*len(plan)>Decimal('.50'):raise CandidateError('budget')
    return {'authorization':'owner-proceed-corrected-full-screen-20261222',
            'model':MODEL,'host':base.HOST,'max_tokens':LIMIT,'reasoning_effort':'none',
            'rates_usd_per_million':['.165','.66'],'price_date':'2026-12-22',
            'prior_retained_usd':str(PRIOR),'per_call_reserved_usd':str(RESERVE),
            'total_retained_ceiling_usd':str(PRIOR+RESERVE*len(plan)),
            'accounting':'full request byte screen, estimated reservation, reconcile returned usage; not exact tokenizer count',
            'slots':[{'case':e['file'],'repetition':r,'case_sha256':e['sha256'],
                      'request_sha256':q.sha256} for e,r,b,q in plan]}


def initialize():
    packet=proposal()
    prior=PREDECESSOR
    if prior.is_symlink() or prior.stat().st_mode & 0o077:raise CandidateError('private_directory')
    lock=os.open(prior/'screen.lock',os.O_CREAT|os.O_RDWR,0o600)
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        review=json.loads((prior/'review.json').read_text())
        if review['gate']!='passed_targeted_timestamp_retest':raise CandidateError('predecessor_review')
        packet['predecessor_hashes']={name:hashlib.sha256((prior/name).read_bytes()).hexdigest()
            for name in ['reservation.json','metadata.json','output.json','review.json']}
        if review['output_sha256']!=packet['predecessor_hashes']['output.json']:
            raise CandidateError('predecessor_changed')
        write_private(prior/'corrected-screen-claim.json',{'directory':str(DIRECTORY),
            'authorization':packet['authorization']})
        DIRECTORY.mkdir(mode=0o700,exist_ok=False)
        write_private(DIRECTORY/'proposal.json',packet)
        return packet
    finally:os.close(lock)


def parse_response(response,bundle,started):
    elapsed=time.monotonic()-started
    if elapsed>60:raise CandidateError('deadline')
    if response.get('model') not in {MODEL,'mistral-small-latest'}:raise CandidateError('response_model')
    choices=response.get('choices',[])
    if len(choices)!=1:raise CandidateError('choices')
    choice=choices[0]
    if choice.get('finish_reason')!='stop' or choice['message'].get('refusal'):
        raise CandidateError('finish_reason')
    usage=response.get('usage',{})
    counts=[usage.get('prompt_tokens'),usage.get('completion_tokens')]
    if any(type(n) is not int or n<0 for n in counts):raise CandidateError('usage')
    if counts[0]>12000 or counts[1]>LIMIT:raise CandidateError('usage_budget')
    text=base.final_text(choice['message']['content'])
    if len(text.encode())>262144:raise CandidateError('response_size')
    payload=validate_candidate_text(text,bundle)
    validate_time_bounds(payload,bundle)
    return CandidateResult(payload,MODEL,'stop',counts[0],counts[1],elapsed)


def validate_time_bounds(payload,bundle):
    """Do not let inferred settlement duration extend supplied evidence times."""
    def instant(value):
        return dt.datetime.fromisoformat(value.replace('Z','+00:00'))
    stamps=[instant(record['timestamp_utc']) for record in bundle['energy_input']['records']]
    stamps += [instant(article['published_at']) for article in bundle['news_summary']['articles']]
    lower,upper=min(stamps),max(stamps)
    for insight in payload['insights']:
        window=insight['time_window']
        if not lower <= instant(window['start']) <= instant(window['end']) <= upper:
            raise CandidateError('unsupported_time_window')


def operation(bundle,request,key,attempt):
    import re
    started=time.monotonic()
    try:
        response=json.loads(base.transport(request.body,key))
        write_private(DIRECTORY/f'metadata-{attempt:02}.json',base.response_metadata(response))
        return parse_response(response,bundle,started)
    except BaseException as error:
        code=error.code if isinstance(error,CandidateError) else 'transport_or_parse'
        if not re.fullmatch(r'[a-z_0-9]{1,64}',code):code='rejected'
        write_private(DIRECTORY/f'diagnostic-{attempt:02}.json',{'code':code,'retry':False})
        raise CandidateError(code) from None


def run_one(key):
    if DIRECTORY.is_symlink() or DIRECTORY.stat().st_mode & 0o077:raise CandidateError('private_directory')
    lock=os.open(DIRECTORY/'run.lock',os.O_CREAT|os.O_RDWR,0o600)
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        packet=json.loads((DIRECTORY/'proposal.json').read_text())
        expected=proposal();expected['predecessor_hashes']=packet['predecessor_hashes']
        if packet!=expected or dt.date.today()!=dt.date(2026,12,22):raise CandidateError('proposal_changed_or_expired')
        for name,digest in packet['predecessor_hashes'].items():
            if hashlib.sha256((PREDECESSOR/name).read_bytes()).hexdigest()!=digest:
                raise CandidateError('predecessor_changed')
        reservations=sorted(DIRECTORY.glob('reservation-*.json'))
        if len(reservations)>=20:raise CandidateError('complete')
        for i,path in enumerate(reservations,1):
            entry=packet['slots'][i-1]
            reserved=json.loads(path.read_text())
            if reserved!={'attempt':i,'reserved_usd':str(RESERVE),**entry}:raise CandidateError('reservation_changed')
            output=json.loads((DIRECTORY/f'output-{i:02}.json').read_text())
            review=json.loads((DIRECTORY/f'review-{i:02}.json').read_text())
            output_hash=hashlib.sha256((DIRECTORY/f'output-{i:02}.json').read_bytes()).hexdigest()
            if review.get('gate')!='passed' or review.get('output_sha256')!=output_hash:
                raise CandidateError('manual_review_required_or_failed')
            if output['request_sha256']!=entry['request_sha256']:raise CandidateError('output_identity')
        i=len(reservations)+1
        entry,rep,bundle,request=slots()[i-1]
        write_private(DIRECTORY/f'reservation-{i:02}.json',{'attempt':i,'reserved_usd':str(RESERVE),**packet['slots'][i-1]})
        try:
            result=within_deadline(partial(operation,bundle,request,key,i))
            cost=(result.input_tokens*RATE_IN+result.output_tokens*RATE_OUT)/Decimal(1000000)
            output={'attempt':i,'case':entry['file'],'repetition':rep,'request_sha256':request.sha256,
                    'result':asdict(result),'usage_cost_usd':str(cost)}
            write_private(DIRECTORY/f'output-{i:02}.json',output)
            return output
        except BaseException:
            write_private(DIRECTORY/f'failure-{i:02}.json',{'outcome':'failed_unknown_or_rejected','retry':False})
            raise
    finally:os.close(lock)
