"""One owner-authorized EU Small4 retest with explicit evidence time bounds."""
from dataclasses import asdict
import datetime as dt
from decimal import Decimal
from functools import partial
import hashlib
import json
import os
import fcntl
from pathlib import Path
import re
import time
from energy_market import mistral_small_screen as screen
from energy_market.retirement_candidates import CandidateError, serialize_request
from energy_market.retirement_first_call import write_private
from energy_market.retirement_deadline import within_deadline

DIRECTORY=Path('/private/tmp/mistral-small4-eu-time-retest-20261222')
PRIOR=Decimal('.39755712')


def prepare():
    entry,rep,bundle,old=screen.slots()[3]
    return prepare_for(bundle,old)


def prepare_for(bundle,old):
    stamps=[r['timestamp_utc'] for r in bundle['energy_input']['records']]
    stamps += [a['published_at'] for a in bundle['news_summary']['articles']]
    lower=min(stamps);upper=max(stamps)
    rule=('Time-window grounding rule: use only supplied energy timestamp_utc and news '
          'published_at values. Do not infer a settlement-period duration, add thirty '
          'minutes, or extend the window using outside knowledge. For this bundle, '
          f'the earliest supplied timestamp is {lower} and latest is {upper}. '
          f'Set every insight time_window.start to {lower} and time_window.end to {upper}. '
          'When earliest and latest are equal, start and end must be identical.\n')
    params=old.parameters();params['messages'][0]['content']=rule+params['messages'][0]['content']
    request=serialize_request(screen.MODEL,params)
    if len(request.body)>12000 or request.sha256==old.sha256:raise CandidateError('request_budget_or_identity')
    return bundle,request


def operation(bundle,request,key):
    started=time.monotonic()
    try:
        response=json.loads(screen.base.transport(request.body,key))
        write_private(DIRECTORY/'metadata.json',screen.base.response_metadata(response))
        return screen.parse_response(response,bundle,started)
    except BaseException as error:
        code=error.code if isinstance(error,CandidateError) else 'transport_or_parse'
        if not re.fullmatch(r'[a-z_0-9]{1,64}',code):code='rejected'
        write_private(DIRECTORY/'diagnostic.json',{'code':code,'retry':False})
        raise CandidateError(code) from None


def run(key):
    if dt.date.today()!=dt.date(2026,12,22):raise CandidateError('price_expired')
    bundle,request=prepare();prior=screen.DIRECTORY
    if prior.is_symlink() or prior.stat().st_mode & 0o077:raise CandidateError('private_directory')
    lock=os.open(prior/'retest.lock',os.O_CREAT|os.O_RDWR,0o600)
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        review=json.loads((prior/'review-04.json').read_text())
        if review['gate']!='failed':raise CandidateError('predecessor_review')
        if PRIOR+screen.RESERVE>Decimal('.50'):raise CandidateError('budget')
        hashes={name:hashlib.sha256((prior/name).read_bytes()).hexdigest()
                for name in ['proposal.json','reservation-04.json','output-04.json','review-04.json','decision.json']}
        if review['output_sha256']!=hashes['output-04.json']:raise CandidateError('predecessor_changed')
        write_private(prior/'time-retest-claim.json',{'directory':str(DIRECTORY),'request_sha256':request.sha256,
                      'authorization':'owner-proceed-with-retest-20261222'})
        DIRECTORY.mkdir(mode=0o700,exist_ok=False)
        write_private(DIRECTORY/'reservation.json',{'authorization':'owner-proceed-with-retest-20261222',
            'host':screen.base.HOST,'model':screen.MODEL,'request_sha256':request.sha256,
            'predecessor_hashes':hashes,'case':'case-02.json','prior_retained_usd':str(PRIOR),
            'reserved_usd':str(screen.RESERVE),'combined_retained_usd':str(PRIOR+screen.RESERVE),
            'max_calls':1,'max_tokens':4096,'reasoning_effort':'none',
            'accounting':'estimated byte-screen reservation; usage captured, no refunds'})
        try:
            result=within_deadline(partial(operation,bundle,request,key))
            cost=(result.input_tokens*screen.RATE_IN+result.output_tokens*screen.RATE_OUT)/Decimal(1000000)
            capture={'request_sha256':request.sha256,'result':asdict(result),'usage_cost_usd':str(cost)}
            write_private(DIRECTORY/'output.json',capture)
            return capture
        except BaseException:
            write_private(DIRECTORY/'failure.json',{'outcome':'failed_unknown_or_rejected','retry':False})
            raise
    finally:os.close(lock)
