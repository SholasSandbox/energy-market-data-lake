"""Pinned EU Small4 baseline adapter. No evaluation fixtures or provider fallback."""
import copy
import datetime as dt
from functools import partial
import http.client
import json
import re
import os
import time
from zoneinfo import ZoneInfo
from energy_market.mistral_api import prepare_mistral_request
from energy_market.retirement_candidates import CandidateError, CandidateResult, serialize_request, validate_candidate_text
from energy_market.retirement_deadline import within_deadline

MODEL='mistral-small-2603'
HOST='api.eu.mistral.ai'
COMPLETENESS=('Summary completeness: explicitly report each supplied non-null energy '
    'metric value with its original metric name or units. Preserve zero, '
    'negative signs and decimal precision. Do not omit the supplied demand '
    'or price values. Confidence is an uncalibrated model score, not measured '
    'accuracy; state this explicitly.\n')


def bounds(bundle):
    stamps=[dt.datetime.fromisoformat(r['timestamp_utc'].replace('Z','+00:00'))
            for r in bundle['energy_input']['records']]
    stamps += [dt.datetime.fromisoformat(a['published_at'].replace('Z','+00:00'))
               for a in bundle['news_summary']['articles']]
    return min(stamps),max(stamps)


def prepare_request(bundle,*,as_of):
    params=prepare_mistral_request(bundle,as_of=as_of).parameters()
    # Preserve the exact source timestamp spelling used in the reviewed screen.
    stamps=[r['timestamp_utc'] for r in bundle['energy_input']['records']]
    stamps += [a['published_at'] for a in bundle['news_summary']['articles']]
    lower=min(stamps,key=lambda v:dt.datetime.fromisoformat(v.replace('Z','+00:00')))
    upper=max(stamps,key=lambda v:dt.datetime.fromisoformat(v.replace('Z','+00:00')))
    rule=('Time-window grounding rule: use only supplied energy timestamp_utc and news '
          'published_at values. Do not infer a settlement-period duration, add thirty '
          'minutes, or extend the window using outside knowledge. For this bundle, '
          f'the earliest supplied timestamp is {lower} and latest is {upper}. '
          f'Set every insight time_window.start to {lower} and time_window.end to {upper}. '
          'When earliest and latest are equal, start and end must be identical.\n')
    params.update(model=MODEL,max_tokens=4096,reasoning_effort='none')
    aggregate=[r for r in bundle['energy_input']['records'] if r.get('dataset') in {'electricity_daily_mean_system_buy_price','electricity_daily_peak_demand_and_mean_system_buy_price','electricity_daily_peak_transmission_demand_itsdo_and_mean_system_buy_price'}]
    aggregate_rule=''
    if aggregate:
        dates=', '.join(sorted({r['date'] for r in aggregate}))
        aggregate_rule=('Aggregation semantics: system_buy_price_gbp_mwh in this bundle is the DAILY MEAN '
            f'system buy price across the complete source day(s) {dates}, not a price of any individual '
            'settlement period. The timestamp is a source-day boundary, not an observed settlement-period '
            'price timestamp. Your summary MUST explicitly say daily mean or daily average and the source '
            'date. Do not describe the daily mean as a settlement-period observation. Demand is unavailable; '
            'do not invent it or imply complete demand coverage.\n')
    if aggregate and any(r.get('demand_mw') is not None for r in aggregate):
        aggregate_rule=aggregate_rule.replace('Demand is unavailable; do not invent it or imply complete demand coverage.',
            'Any supplied demand_mw is the DAILY PEAK for the source date, not instantaneous demand. Explicitly label it daily peak demand in the summary.')
    if any(r.get('dataset')=='electricity_daily_peak_transmission_demand_itsdo_and_mean_system_buy_price' for r in aggregate):
        aggregate_rule += ('Demand definition: demand_mw is DAILY PEAK TRANSMISSION DEMAND (ITSDO). '
            'The summary MUST explicitly include daily peak transmission demand and ITSDO. '
            'It is initial transmission-system demand, not ATL actual total load or INDO national demand.\n')
    params['messages'][0]['content']=aggregate_rule+COMPLETENESS+rule+params['messages'][0]['content']
    request=serialize_request(MODEL,params)
    if len(request.body)>12000:raise CandidateError('input_budget')
    return request


def select_bundle(bundle,*,as_of):
    from energy_market.ai_orchestration import validate_payload
    if as_of.tzinfo is None:raise CandidateError('invalid_as_of')
    if any(validate_payload(value,contract) for value,contract in [
        (bundle,'ai_input_bundle'),(bundle.get('energy_input',{}),'energy_input'),
        (bundle.get('news_summary',{}),'news_summary')]):raise CandidateError('input_schema')
    records=bundle['energy_input']['records']
    if not records:raise CandidateError('missing_evidence')
    today=as_of.astimezone(ZoneInfo('Europe/London')).date()
    if any(not 0 <= (today-dt.date.fromisoformat(r['date'])).days <= 1 for r in records):
        raise CandidateError('stale_source_date')
    fresh=[a for a in bundle['news_summary']['articles'] if 0 <=
        (as_of-dt.datetime.fromisoformat(a['published_at'].replace('Z','+00:00'))).total_seconds() <= 168*3600]
    if not fresh:raise CandidateError('missing_fresh_news')
    fresh.sort(key=lambda a:(dt.datetime.fromisoformat(a['published_at'].replace('Z','+00:00')),a['url']),reverse=True)
    selected=copy.deepcopy(bundle);picked=[];skipped=0;request=None
    for article in fresh:
        selected['news_summary']['articles']=copy.deepcopy(picked+[article])
        try:trial=prepare_request(selected,as_of=as_of)
        except CandidateError as error:
            if error.code=='input_budget':
                skipped+=1;continue
            raise
        picked.append(article);request=trial
        if len(picked)==6:break
    if not picked:raise CandidateError('input_budget')
    selected['news_summary']['articles']=copy.deepcopy(picked)
    return selected,request,{'source_articles':len(bundle['news_summary']['articles']),
        'fresh_articles':len(fresh),'model_articles':len(picked),'oversized_articles_skipped':skipped}


def eu_transport(body,key):
    connection=http.client.HTTPSConnection(HOST,timeout=5)
    try:
        connection.connect();connection.sock.settimeout(55)
        connection.request('POST','/v1/chat/completions',body=body,headers={
            'Authorization':'Bearer '+key,'Content-Type':'application/json'})
        response=connection.getresponse()
        if response.status!=200:raise CandidateError('provider_http_'+str(response.status))
        raw=response.read(262145)
        if len(raw)>262144:raise CandidateError('response_size')
        return raw
    finally:connection.close()


def invoke_prepared(bundle,request,key,transport):
    started=time.monotonic()
    try:
        response=json.loads(transport(request.body,key))
        if response.get('model')!=MODEL:raise CandidateError('response_model')
        choices=response.get('choices',[])
        if len(choices)!=1:raise CandidateError('choices')
        choice=choices[0];message=choice['message']
        if choice.get('finish_reason')!='stop' or message.get('refusal'):raise CandidateError('finish_reason')
        # Explicit none mode: accept final text only; reject reasoning/tool blocks.
        content=message['content']
        if isinstance(content,list):
            if not content or any(not isinstance(c,dict) or c.get('type')!='text' or
                                 not isinstance(c.get('text'),str) for c in content):raise CandidateError('content')
            content=''.join(c['text'] for c in content)
        if not isinstance(content,str):raise CandidateError('content')
        usage=response['usage'];counts=[usage.get('prompt_tokens'),usage.get('completion_tokens')]
        if any(type(n) is not int or n<0 for n in counts):raise CandidateError('usage')
        if counts[0]>12000 or counts[1]>4096:raise CandidateError('usage_budget')
        payload=validate_candidate_text(content,bundle)
        aggregate=[r for r in bundle['energy_input']['records'] if r.get('dataset') in {'electricity_daily_mean_system_buy_price','electricity_daily_peak_demand_and_mean_system_buy_price','electricity_daily_peak_transmission_demand_itsdo_and_mean_system_buy_price'}]
        if aggregate:
            for insight in payload['insights']:
                summary=insight['summary']
                if not re.search(r'\bdaily\s+(?:mean|average)\b',summary,re.I) or any(r['date'] not in summary for r in aggregate):
                    raise CandidateError('aggregation_semantics')
                if any(r.get('demand_mw') is not None for r in aggregate) and not re.search(r'\bdaily\s+peak(?:\s+transmission)?\s+demand\b',summary,re.I):
                    raise CandidateError('demand_aggregation_semantics')
                if any(r.get('dataset')=='electricity_daily_peak_transmission_demand_itsdo_and_mean_system_buy_price' for r in aggregate):
                    if 'ITSDO' not in summary.upper() or not re.search(r'\bdaily\s+peak\s+transmission\s+demand\b',summary,re.I):
                        raise CandidateError('demand_definition')
        lower,upper=bounds(bundle)
        for insight in payload['insights']:
            w=insight['time_window']
            if (dt.datetime.fromisoformat(w['start'].replace('Z','+00:00'))!=lower or
                dt.datetime.fromisoformat(w['end'].replace('Z','+00:00'))!=upper):raise CandidateError('unsupported_time_window')
        elapsed=time.monotonic()-started
        if elapsed>60:raise CandidateError('deadline')
        return CandidateResult(payload,MODEL,'stop',counts[0],counts[1],elapsed)
    except CandidateError:raise
    except Exception:raise CandidateError('provider_transport_or_response') from None


def invoke_runtime(bundle,*,secret_client,secret_arn,as_of,transport=eu_transport,supervise=within_deadline):
    selected,request,selection=select_bundle(bundle,as_of=as_of)
    # Pin to the account encoded in the trusted Lambda data bucket setting.
    # The event and the model cannot choose the account or the secret.
    bucket = re.fullmatch(r'energy-market-lake-([0-9]{12})-[0-9]{8}', os.environ.get('DATA_BUCKET', ''))
    if not bucket or not re.fullmatch(
        rf'arn:aws:secretsmanager:eu-west-2:{bucket[1]}:secret:energy-market/mistral-small4-eu-[A-Za-z0-9]{{6}}',
        secret_arn,
    ):
        raise CandidateError('secret_reference')
    try:
        secret=json.loads(secret_client.get_secret_value(SecretId=secret_arn)['SecretString'])
        key=secret['api_key']
        if not isinstance(key,str) or not re.fullmatch(r'[A-Za-z0-9_-]{16,512}',key):raise ValueError()
    except Exception:raise CandidateError('secret_access') from None
    result=supervise(partial(invoke_prepared,selected,request,key,transport))
    return result,selection
