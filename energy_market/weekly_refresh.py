"""Weekly GB input refresh, using existing ingestion/Glue/catalog/Athena resources."""
import copy
import datetime as dt
import json
import math
import os
import re
import time
import urllib.request
import urllib.parse
import urllib.error
import uuid
from zoneinfo import ZoneInfo

BUCKET = os.environ.get('DATA_BUCKET', '')
DATABASE='energy_market_lake'
TABLE='curated_dataset_electricity_e4e5001aa3d13e5189281de35cbc1cb9'
JOB='energy-market-etl-raw-to-parquet'
INPUT_KEY='dashboard/weekly-ai-input.json'


def target_date(as_of):
    if as_of.tzinfo is None:raise ValueError('aware clock required')
    return (as_of.astimezone(ZoneInfo('Europe/London')).date()-dt.timedelta(days=1)).isoformat()


def expected_periods(day):
    date=dt.date.fromisoformat(day);zone=ZoneInfo('Europe/London')
    start=dt.datetime.combine(date,dt.time(),zone).astimezone(dt.UTC)
    end=dt.datetime.combine(date+dt.timedelta(days=1),dt.time(),zone).astimezone(dt.UTC)
    return int((end-start).total_seconds()/1800)


def register_partition(glue,s3,day):
    dt.date.fromisoformat(day)
    location=f'curated/dataset=electricity/source=elexon/region=gb/date={day}/'
    objects=s3.list_objects_v2(Bucket=BUCKET,Prefix=location,MaxKeys=20).get('Contents',[])
    if not any(x['Key'].endswith('.parquet') for x in objects):raise ValueError('missing curated parquet')
    values=['elexon','gb',day]
    try:
        existing=glue.get_partition(DatabaseName=DATABASE,TableName=TABLE,PartitionValues=values)['Partition']
    except glue.exceptions.EntityNotFoundException:
        table=glue.get_table(DatabaseName=DATABASE,Name=TABLE)['Table']
        descriptor=copy.deepcopy(table['StorageDescriptor']);descriptor['Location']='s3://'+BUCKET+'/'+location
        glue.create_partition(DatabaseName=DATABASE,TableName=TABLE,
            PartitionInput={'Values':values,'StorageDescriptor':descriptor})
    else:
        if existing['StorageDescriptor']['Location'].rstrip('/')!=('s3://'+BUCKET+'/'+location).rstrip('/'):
            raise ValueError('catalog partition location mismatch')


def query_sql(day):
    dt.date.fromisoformat(day)
    return (f'SELECT COUNT(*) AS n, COUNT(DISTINCT settlement_period) AS periods, '
        f'MIN(settlement_period) AS first_period, MAX(settlement_period) AS last_period, '
        f'MAX(demand_mw) AS peak_demand_mw, AVG(system_buy_price) AS buy_price, '
        f'COUNT(demand_mw) AS demand_count, COUNT(system_buy_price) AS price_count '
        f'FROM "{DATABASE}"."{TABLE}" WHERE source=\'elexon\' AND region=\'gb\' AND date=\'{day}\'')


def dashboard_from_row(row,day):
    expected=expected_periods(day)
    for key in ['n','periods','demand_count','price_count']:
        if int(row[key])!=expected:raise ValueError('incomplete or duplicate settlement coverage')
    if int(row['first_period'])!=1 or int(row['last_period'])!=expected:raise ValueError('settlement range')
    peak=float(row['peak_demand_mw']);price=float(row['buy_price'])
    if not math.isfinite(peak) or peak<0 or not math.isfinite(price):raise ValueError('invalid market values')
    return {'metadata':{'asOf':day+' 23:59:59 UTC','latestDate':day,'region':'GB',
            'table':TABLE,'bucket':BUCKET,'dataFreshness':f'Weekly snapshot ({expected}/{expected} settlement rows)',
            'aggregation':'Daily peak demand and mean system buy price; source date is authoritative'},
        'overview':{'summaryCards':[{'label':'Market Price','value':str(price)+' GBP/MWh'},
                                    {'label':'Peak Demand','value':str(peak)+' MW'}]}}


def price_only_input(s3,day,curated_row):
    """Use complete raw prices, never a biased partial-join mean or partial demand peak."""
    key=f'raw/source=elexon/dataset=system_prices/date={day}/payload.json'
    response = s3.get_object(Bucket=BUCKET, Key=key)
    version = response.get('VersionId')
    if not version or version == 'null':
        raise ValueError('raw price version unavailable')
    raw = json.loads(response['Body'].read())
    rows=raw.get('data',[]) if isinstance(raw,dict) else raw
    rows=[r for r in rows if r.get('settlementDate')==day]
    expected=expected_periods(day)
    if len(rows)!=expected or {r.get('settlementPeriod') for r in rows}!=set(range(1,expected+1)):
        raise ValueError('incomplete or duplicate raw price periods')
    values=[float(r['systemBuyPrice']) for r in rows]
    if not all(math.isfinite(x) for x in values):raise ValueError('invalid raw prices')
    stamp=day+'T23:59:59Z'
    coverage={'source_date':day,'price_periods':expected,'expected_periods':expected,
              'curated_demand_periods':int(curated_row['demand_count']),
              'limitation':'Daily mean buy price from complete raw system prices; demand unavailable because demand coverage is incomplete. Do not infer demand or describe a full-day demand peak.'}
    record={'source':'elexon','dataset':'electricity_daily_mean_system_buy_price',
            'region':'gb','timestamp_utc':stamp,'date':day,'settlement_period':None,
            'demand_mw':None,'system_buy_price_gbp_mwh':sum(values)/len(values),
            'system_sell_price_gbp_mwh':None,'day_ahead_price_eur_mwh':None,
            'source_reference':'s3://'+BUCKET+'/'+key}
    return {'metadata':{'latestDate':day,'coverage':coverage,'price_version_id':version},
            'energy_input':{'schema_version':'energy_input_v1','generated_at':stamp,'records':[record]}}


class DemandCoverageError(ValueError):
    """An incomplete alternative demand feed cannot supply a daily peak."""


def settlement_bounds(day):
    date=dt.date.fromisoformat(day);zone=ZoneInfo('Europe/London')
    return (dt.datetime.combine(date,dt.time(),zone).astimezone(dt.UTC),
            dt.datetime.combine(date+dt.timedelta(days=1),dt.time(),zone).astimezone(dt.UTC))


def fetch_itsdo(day):
    start,end=settlement_bounds(day)
    query=urllib.parse.urlencode({'publishDateTimeFrom':start.isoformat(),
        'publishDateTimeTo':(end+dt.timedelta(hours=3)).isoformat(),'format':'json'})
    url='https://data.elexon.co.uk/bmrs/api/v1/datasets/ITSDO?'+query
    with urllib.request.urlopen(url,timeout=20) as response:
        raw=response.read(1048577)
    if len(raw)>1048576:raise DemandCoverageError('demand response size')
    try:return json.loads(raw)
    except (ValueError,UnicodeError):raise DemandCoverageError('invalid ITSDO JSON') from None


def validated_itsdo(raw,day):
    rows=raw.get('data',[]) if isinstance(raw,dict) else raw
    if not isinstance(rows,list) or any(not isinstance(r,dict) for r in rows):
        raise DemandCoverageError('invalid ITSDO rows')
    rows=[r for r in rows if r.get('settlementDate')==day]
    if any(type(r.get('settlementPeriod')) is not int for r in rows):
        raise DemandCoverageError('invalid ITSDO period type')
    expected=expected_periods(day);start,end=settlement_bounds(day)
    if len(rows)!=expected or {r.get('settlementPeriod') for r in rows}!=set(range(1,expected+1)):
        raise DemandCoverageError('incomplete or duplicate ITSDO periods')
    values=[]
    for row in rows:
        try:
            if isinstance(row.get('demand'),bool):raise DemandCoverageError('invalid ITSDO quantity type')
            value=float(row['demand'])
            stamp=dt.datetime.fromisoformat(row['startTime'].replace('Z','+00:00'))
            if row.get('dataset')!='ITSDO' or not math.isfinite(value) or value<0:
                raise DemandCoverageError('invalid ITSDO quantity or dataset')
            if stamp!=start+dt.timedelta(minutes=30*(row['settlementPeriod']-1)):
                raise DemandCoverageError('ITSDO period timestamp mismatch')
            values.append(value)
        except (KeyError,TypeError,ValueError) as error:
            if isinstance(error,DemandCoverageError):raise
            raise DemandCoverageError('invalid ITSDO row') from None
    return max(values),expected


def add_transmission_demand(payload,s3,day,raw):
    peak,count=validated_itsdo(raw,day)
    result=copy.deepcopy(payload);coverage=result['metadata']['coverage']
    raw_key=f'raw/source=elexon/dataset=itsdo/date={day}/payload.json'
    saved=s3.put_object(Bucket=BUCKET,Key=raw_key,Body=json.dumps(raw).encode(),ContentType='application/json') or {}
    record=result['energy_input']['records'][0]
    price_reference=record['source_reference']
    record['dataset']='electricity_daily_peak_transmission_demand_itsdo_and_mean_system_buy_price'
    record['demand_mw']=peak
    coverage.update(demand_periods=count,demand_dataset='ITSDO',
        limitation='Daily peak initial transmission system demand (ITSDO) and daily mean system buy price. ITSDO is not ATL actual total load or INDO national demand; ATL history is unchanged.')
    report={'source_date':day,'daily_peak_transmission_demand_mw':peak,
        'daily_mean_system_buy_price_gbp_mwh':record['system_buy_price_gbp_mwh'],
        'coverage':copy.deepcopy(coverage),'sources':{'demand':'s3://'+BUCKET+'/'+raw_key,
        'demand_version_id':saved.get('VersionId'),'price':price_reference}}
    # Only the raw-price branch reads a single versioned object. A complete
    # Athena partition has no corresponding single S3 object version.
    if 'price_version_id' in result['metadata']:
        report['sources']['price_version_id'] = result['metadata']['price_version_id']
    key=f'curated/source=weekly_refresh/dataset=validated_energy/date={day}/run_id={uuid.uuid4().hex}/payload.json'
    s3.put_object(Bucket=BUCKET,Key=key,Body=json.dumps(report).encode(),ContentType='application/json')
    record['source_reference']='s3://'+BUCKET+'/'+key
    return result


def export_input(athena,s3,day,*,clock=time.monotonic,sleep=time.sleep,demand_fetch=fetch_itsdo):
    start=clock()
    query=athena.start_query_execution(QueryString=query_sql(day),
        QueryExecutionContext={'Database':DATABASE},WorkGroup='energy-market-workgroup',
        ResultConfiguration={'OutputLocation':f's3://{BUCKET}/athena-results/'})['QueryExecutionId']
    while True:
        execution=athena.get_query_execution(QueryExecutionId=query)['QueryExecution']
        status=execution['Status']['State']
        if status in {'FAILED','CANCELLED'}:raise ValueError('Athena refresh failed')
        if status=='SUCCEEDED':break
        if clock()-start>=60:
            athena.stop_query_execution(QueryExecutionId=query);raise TimeoutError('Athena refresh deadline')
        sleep(2)
    if execution.get('Statistics',{}).get('DataScannedInBytes',0)>100*1024*1024:
        raise ValueError('Athena refresh scan allowance exceeded')
    rows=athena.get_query_results(QueryExecutionId=query)['ResultSet']['Rows']
    if len(rows)!=2:raise ValueError('unexpected aggregate result')
    columns=[x.get('VarCharValue','') for x in rows[0]['Data']]
    values=[x.get('VarCharValue','') for x in rows[1]['Data']]
    row=dict(zip(columns,values))
    try:
        payload=dashboard_from_row(row,day)
    except ValueError as error:
        if 'coverage' not in str(error):raise
        payload=price_only_input(s3,day,row)
    from energy_market.news_ai import build_energy_input
    from energy_market.ai_orchestration import validate_payload
    if 'energy_input' not in payload:
        payload['energy_input']=build_energy_input(payload)
        payload['energy_input']['records'][0]['dataset']='electricity_daily_peak_demand_and_mean_system_buy_price'
        payload['energy_input']['records'][0]['source_reference']=f's3://{BUCKET}/curated/dataset=electricity/source=elexon/region=gb/date={day}/'
        payload['metadata']['coverage']={'source_date':day,'price_periods':expected_periods(day),
            'expected_periods':expected_periods(day),'curated_demand_periods':expected_periods(day),
            'limitation':'Daily peak demand and daily mean buy price from complete settlement coverage.'}
    if demand_fetch is not None:
        try:
            payload=add_transmission_demand(payload,s3,day,demand_fetch(day))
        except (DemandCoverageError,urllib.error.URLError,TimeoutError) as error:
            # Preserve the working price-only path; never fabricate missing demand.
            payload['metadata']['coverage'].update(itsdo_status='unavailable_or_incomplete',
                demand_periods=0,demand_dataset='ITSDO',
                limitation='ITSDO demand unavailable or incomplete; no daily transmission peak reported. Price data remain separately validated.')
            payload['energy_input']['records'][0]['demand_mw']=None
            payload['energy_input']['records'][0]['dataset']='electricity_daily_mean_system_buy_price'
    if validate_payload(payload['energy_input'],'energy_input'):raise ValueError('energy contract')
    s3.put_object(Bucket=BUCKET,Key=INPUT_KEY,Body=json.dumps(payload).encode(),ContentType='application/json')
    return {'status':'weekly_input_refreshed','date':day,'settlement_rows':expected_periods(day),
            'dashboard_data_key':INPUT_KEY,'query_id':query,'coverage':payload['metadata']['coverage']}


def refresh(s3,lambda_client,glue,athena,*,as_of,clock=time.monotonic,sleep=time.sleep,demand_fetch=fetch_itsdo):
    if not BUCKET:
        raise ValueError("DATA_BUCKET is required for weekly refresh")
    day=target_date(as_of)
    response=lambda_client.invoke(FunctionName='energy-market-elexon-ingest',InvocationType='RequestResponse',
        Payload=json.dumps({'date':day}).encode())
    if response.get('FunctionError'):raise ValueError('GB ingestion function failed')
    ingested=json.loads(response['Payload'].read())
    required={f'raw/source=elexon/dataset={dataset}/date={day}/payload.json' for dataset in ['atl','system_prices']}
    if not required.issubset(set(ingested.get('s3_keys',[]))):raise ValueError('GB raw inputs missing')
    # Partial results from other sources do not establish GB coverage; aggregate validation below must pass.
    job=glue.start_job_run(JobName=JOB,Timeout=5)['JobRunId'];start=clock()
    while True:
        state=glue.get_job_run(JobName=JOB,RunId=job)['JobRun']['JobRunState']
        if state=='SUCCEEDED':break
        if state in {'FAILED','STOPPED','TIMEOUT','ERROR','EXPIRED'}:raise ValueError('weekly ETL failed')
        if clock()-start>=330:
            glue.batch_stop_job_run(JobName=JOB,JobRunIds=[job]);raise TimeoutError('weekly ETL deadline')
        sleep(5)
    register_partition(glue,s3,day)
    result=export_input(athena,s3,day,clock=clock,sleep=sleep,demand_fetch=demand_fetch)
    result.update(glue_run_id=job,non_gb_warning_count=len(ingested.get('warnings',[])))
    return result


def profile_key(run_id):
    from energy_market.ai_orchestration import validate_run_id
    validate_run_id(run_id)
    return f'snapshots/run_id={run_id}/power_profile_v1.json'


def _electricity_sources(record, references, coverage, run_id):
    from energy_market.news_ai import PRIVATE_REFERENCE_DATE_RE
    day = coverage['source_date']
    expected = expected_periods(day)
    date_match = PRIVATE_REFERENCE_DATE_RE.search(record['source_reference'])
    if (record['date'] != day or not date_match or date_match[1] != day
            or record['source'] != 'elexon' or record['region'] != 'gb'
            or coverage['expected_periods'] != expected or coverage['price_periods'] != expected):
        raise ValueError('weekly electricity date, source or coverage mismatch')
    has_peak = record['demand_mw'] is not None
    if (coverage.get('demand_periods', 0) != (expected if has_peak else 0)
            or (has_peak and coverage.get('demand_dataset') != 'ITSDO')):
        raise ValueError('weekly ITSDO coverage mismatch')

    # Both calculations use the same immutable half-hourly series. The trend
    # file has mean demand, which cannot substantiate a peak demand claim.
    metrics = {'system_buy_price_gbp_mwh': 'Daily mean system buy price (GBP/MWh)'}
    if has_peak:
        metrics['demand_mw'] = 'Daily peak transmission demand (ITSDO, MW)'
    target = '/' + profile_key(run_id)
    sources = []
    for ref in references:
        if (ref['source'] != record['source'] or ref['reference'] != record['source_reference']
                or ref['metric'] not in metrics or record.get(ref['metric']) is None):
            raise ValueError('weekly energy reference mismatch')
        sources.append({'label': f"Elexon | {day} | {metrics[ref['metric']]}", 'url': target})
    if {ref['metric'] for ref in references} != set(metrics):
        raise ValueError('missing weekly energy citation')

    return sources


def _check_public_snapshot(payload, news_links):
    for link in news_links:
        url = urllib.parse.urlsplit(link['url'])
        if url.scheme not in ('http', 'https') or not url.hostname or url.username is not None:
            raise ValueError('unsafe weekly news link')
    if re.search(r's3://|arn:aws:|file://|local://|amazonaws\.com|x-amz-|(?<![.\w])\d{12}\b|curated/source=',
                 json.dumps(payload), re.I):
        raise ValueError('private reference in public snapshot')


def build_weekly_snapshot(energy_input, news, insight, summary, run_id):
    """Build only the public snapshot. Replay needs no provider or storage client."""
    from energy_market.news_ai import build_snapshot
    record, = energy_input['records']
    coverage = summary['weekly_input_coverage']
    analysis = insight['insights'][0]
    sources = _electricity_sources(record, analysis['energy_references'], coverage, run_id)
    articles = news['articles']
    selected = summary.get('model_articles')
    if (summary.get('source_articles') != len(articles)
            or type(selected) is not int or not 1 <= selected <= len(articles)):
        raise ValueError('weekly news selection mismatch')
    dates = {(a['publisher'], a['title'], a['url']): a['published_at'][:10] for a in articles}
    news_sources = []
    for ref in analysis['news_references']:
        published = dates.get((ref['publisher'], ref['title'], ref['url']))
        if not published:
            raise ValueError('weekly news reference mismatch')
        news_sources.append({'label': f"{ref['publisher']} | Published {published}", 'url': ref['url']})

    payload = apply_weekly_snapshot_metadata(build_snapshot(energy_input, news, insight), coverage)
    payload['insights'][0]['sources'] = sources + news_sources
    displayed = payload['news_articles']
    card = next(c for c in payload['summary_cards'] if c['label'] == 'Energy News')
    card.update(label='Curated energy news',
                trend=f'{len(displayed)} displayed · {selected} selected for model input')
    days = [a['published_at'][:10] for a in articles]
    checks = {c['label']: c for c in payload['data_quality']['checks']}
    checks['Power evidence contract']['detail'] = (
        f"Elexon GB electricity for {record['date']}. See the linked settlement periods for each calculation.")
    checks['Energy news contract']['detail'] = (
        f'Curated feeds published {min(days)} to {max(days)}. {len(articles)} curated · {card["trend"]}.')
    _check_public_snapshot(payload, displayed + news_sources)
    return payload


def apply_weekly_snapshot_metadata(payload,coverage):
    """Make source coverage and uncalibrated confidence visible in public contract."""
    payload=copy.deepcopy(payload)
    expected=int(coverage['expected_periods']);prices=int(coverage['price_periods'])
    demand=int(coverage.get('demand_periods',coverage['curated_demand_periods']));day=coverage['source_date']
    payload['metadata']['data_freshness']=f'Weekly electricity source date {day}; prices {prices}/{expected} periods; demand {demand}/{expected} periods'
    payload['data_quality']['status']='watch'
    payload['data_quality']['checks'].append({'label':'Weekly source coverage','status':'watch' if demand!=expected else 'ok',
        'detail':f'System prices {prices}/{expected}; demand {demand}/{expected}. '+coverage['limitation']})
    payload['data_quality']['checks'].append({'label':'Model confidence','status':'watch',
        'detail':'Model-supplied uncalibrated score; not measured accuracy or probability of market safety.'})
    for card in payload['summary_cards']:
        if card['label']=='Power Price':card['trend']=f'Daily mean from {prices}/{expected} source periods'
        if card['label']=='Power Demand':
            if coverage.get('demand_dataset')=='ITSDO':
                card['label']='Peak transmission demand (ITSDO)'
                card['trend']=f'Daily peak initial transmission demand from {demand}/{expected} periods' if demand==expected else 'Unavailable: no validated complete ITSDO day'
            elif demand!=expected:card['trend']=f'Unavailable: incomplete demand coverage ({demand}/{expected})'
    return payload


def build_power_profile(raw_prices, raw_demand, day):
    """Public half-hourly electricity data; demand MW is never traded volume."""
    count=expected_periods(day);start,_=settlement_bounds(day)
    rows=raw_prices.get('data',[]) if isinstance(raw_prices,dict) else raw_prices
    if not isinstance(rows,list) or any(not isinstance(r,dict) for r in rows):
        raise ValueError('invalid power price rows')
    rows=[r for r in rows if r.get('settlementDate')==day]
    if len(rows)!=count or any(type(r.get('settlementPeriod')) is not int for r in rows) or {r['settlementPeriod'] for r in rows}!=set(range(1,count+1)):
        raise ValueError('incomplete or duplicate power price periods')
    demand={}
    if raw_demand is not None:
        try:
            validated_itsdo(raw_demand,day)
        except DemandCoverageError:
            pass  # Price chart remains truthful; invalid demand is unavailable.
        else:
            dr=raw_demand.get('data',[]) if isinstance(raw_demand,dict) else raw_demand
            demand={r['settlementPeriod']:float(r['demand']) for r in dr if r.get('settlementDate')==day}
    points=[]
    for r in sorted(rows,key=lambda x:x['settlementPeriod']):
        stamp=start+dt.timedelta(minutes=30*(r['settlementPeriod']-1))
        if dt.datetime.fromisoformat(r['startTime'].replace('Z','+00:00'))!=stamp:
            raise ValueError('power price timestamp mismatch')
        values=[]
        for key in ['systemBuyPrice','systemSellPrice']:
            value=r.get(key)
            if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value):
                raise ValueError('invalid power price value')
            values.append(value)
        points.append({'settlement_period':r['settlementPeriod'],
            'start_utc':stamp.isoformat().replace('+00:00','Z'),
            'local_time':stamp.astimezone(ZoneInfo('Europe/London')).strftime('%H:%M %Z'),
            'buy_price_gbp_mwh':values[0],'sell_price_gbp_mwh':values[1],
            'demand_mw':demand.get(r['settlementPeriod'])})
    return {'schema_version':'power_profile_v1','commodity':'electricity','region':'GB',
        'source_date':day,'generated_at':dt.datetime.now(dt.UTC).isoformat().replace('+00:00','Z'),
        'expected_periods':count,'demand_periods':len(demand),
        'price_definition':'Elexon system buy/sell imbalance prices; not day-ahead or executed trade prices',
        'demand_definition':'Initial transmission system demand (ITSDO), MW; not traded volume',
        'sources':{'prices':'https://bmrs.elexon.co.uk/system-prices','demand':'https://bmrs.elexon.co.uk/demand'},
        'points':points}


def publish_power_profile(s3, dashboard_bucket, day, run_id, energy_record):
    def read(dataset):
        key=f'raw/source=elexon/dataset={dataset}/date={day}/payload.json'
        response=s3.get_object(Bucket=BUCKET,Key=key)
        return json.loads(response['Body'].read()),response.get('VersionId')
    prices,pv=read('system_prices')
    try:
        demand,dv=read('itsdo')
    except s3.exceptions.NoSuchKey:
        demand,dv=None,None
    profile=build_power_profile(prices,demand,day)
    mean=sum(p['buy_price_gbp_mwh'] for p in profile['points'])/len(profile['points'])
    if not math.isclose(mean,energy_record['system_buy_price_gbp_mwh'],rel_tol=1e-12,abs_tol=1e-8):
        raise ValueError('price source revised after input; refresh before publication')
    if energy_record.get('demand_mw') is not None:
        if profile['demand_periods'] != profile['expected_periods']:
            raise ValueError('incomplete ITSDO profile for published peak')
        if max(p['demand_mw'] for p in profile['points'])!=energy_record['demand_mw']:
            raise ValueError('demand source revised after input')
    if energy_record.get('demand_mw') is None:
        for point in profile['points']:point['demand_mw']=None
        profile['demand_periods']=0
    body=json.dumps(profile,allow_nan=False).encode()
    for key in [profile_key(run_id),'power_profile_v1.json']:
        s3.put_object(Bucket=dashboard_bucket,Key=key,Body=body,ContentType='application/json',CacheControl='max-age=60,must-revalidate')
    return {'price_version_id':pv,'demand_version_id':dv,'points':len(profile['points'])}


def add_seven_day_means(days):
    """Equal-weight trailing seven calendar days, never skip missing days."""
    result=copy.deepcopy(days)
    for i,row in enumerate(result):
        for metric in ['price_gbp_mwh','demand_mw']:
            window=result[max(0,i-6):i+1]
            consecutive=len(window)==7 and all(dt.date.fromisoformat(window[j]['date'])-dt.date.fromisoformat(window[j-1]['date'])==dt.timedelta(days=1) for j in range(1,7))
            values=[r[metric] for r in window]
            row[metric+'_ma7']=sum(values)/7 if consecutive and all(v is not None for v in values) else None
    return result


def build_power_trends(price_by_day, demand_raw, end_day):
    end=dt.date.fromisoformat(end_day);days=[]
    for offset in range(13,-1,-1):
        day=(end-dt.timedelta(days=offset)).isoformat();expected=expected_periods(day)
        row={'date':day,'expected_periods':expected,'price_periods':0,'demand_periods':0,'price_gbp_mwh':None,'demand_mw':None}
        try:
            profile=build_power_profile(price_by_day.get(day,[]),None,day)
        except (ValueError,KeyError,TypeError):pass
        else:
            row['price_gbp_mwh']=sum(p['buy_price_gbp_mwh'] for p in profile['points'])/expected
            row['price_periods']=expected
        try:validated_itsdo(demand_raw,day)
        except DemandCoverageError:pass
        else:
            rows=demand_raw.get('data',[]) if isinstance(demand_raw,dict) else demand_raw
            row['demand_mw']=sum(float(r['demand']) for r in rows if r.get('settlementDate')==day)/expected
            row['demand_periods']=expected
        days.append(row)
    return {'schema_version':'power_trends_v1','commodity':'electricity','region':'GB',
        'source_date':end_day,'generated_at':dt.datetime.now(dt.UTC).isoformat().replace('+00:00','Z'),
        'window_days':7,'method':'Trailing seven consecutive complete daily means, including the labelled day; equal weight per calendar day. Gaps are not interpolated.',
        'price_definition':'Daily mean Elexon system buy imbalance price, GBP/MWh; not day-ahead or executed trade price',
        'demand_definition':'Daily mean initial transmission system demand (ITSDO), MW; not daily peak or traded volume',
        'points':add_seven_day_means(days)}


def publish_power_trends(s3, dashboard_bucket, day, run_id, *, clock=time.monotonic):
    """Bounded history refresh; source gaps produce nulls rather than fake averages."""
    started=clock();end=dt.date.fromisoformat(day);start_day=(end-dt.timedelta(days=13)).isoformat()
    start,_=settlement_bounds(start_day);_,finish=settlement_bounds(day)
    def fetch(url):
        with urllib.request.urlopen(url,timeout=8) as response:body=response.read(2097153)
        if len(body)>2097152:raise ValueError('history response size')
        return json.loads(body)
    query=urllib.parse.urlencode({'publishDateTimeFrom':start.isoformat(),
        'publishDateTimeTo':(finish+dt.timedelta(hours=3)).isoformat(),'format':'json'})
    demand=[];price_by_day={};sources={}
    try:demand=fetch('https://data.elexon.co.uk/bmrs/api/v1/datasets/ITSDO?'+query)
    except (ValueError,urllib.error.URLError,TimeoutError):pass
    for offset in range(13,-1,-1):
        date=(end-dt.timedelta(days=offset)).isoformat();key=f'raw/source=elexon/dataset=system_prices/date={date}/payload.json'
        try:
            response=s3.get_object(Bucket=BUCKET,Key=key)
            price_by_day[date]=json.loads(response['Body'].read());sources[date]=response.get('VersionId')
        except s3.exceptions.NoSuchKey:
            if clock()-started>=75:continue
            try:
                raw=fetch('https://data.elexon.co.uk/bmrs/api/v1/balancing/settlement/system-prices/'+date+'?format=json')
                build_power_profile(raw,None,date)
            except (ValueError,KeyError,TypeError,urllib.error.URLError,TimeoutError):continue
            saved=s3.put_object(Bucket=BUCKET,Key=key,Body=json.dumps(raw,allow_nan=False).encode(),ContentType='application/json')
            price_by_day[date]=raw;sources[date]=(saved or {}).get('VersionId')
    profile=build_power_trends(price_by_day,demand,day)
    # Retain full demand response and input version references privately for replay.
    key=f'curated/source=weekly_refresh/dataset=power_history/date={day}/run_id={run_id}/payload.json'
    s3.put_object(Bucket=BUCKET,Key=key,Body=json.dumps({'demand_raw':demand,'price_version_ids':sources,'profile':profile},allow_nan=False).encode(),ContentType='application/json')
    for key in [f'snapshots/run_id={run_id}/power_trends_v1.json','power_trends_v1.json']:
        s3.put_object(Bucket=dashboard_bucket,Key=key,Body=json.dumps(profile,allow_nan=False).encode(),ContentType='application/json',CacheControl='max-age=60,must-revalidate')
    return profile
