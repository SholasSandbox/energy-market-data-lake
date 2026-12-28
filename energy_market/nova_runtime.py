"""Proposed London Nova route: bounded fresh evidence and strict reference checks.

No clients, IAM changes, retries, publication or automatic provider fallback.
The handler explicitly selects this route through deployment configuration.
"""
import copy
import datetime as dt
from zoneinfo import ZoneInfo

from energy_market.ai_orchestration import validate_payload
from energy_market.retirement_candidates import (
    CandidateError, invoke_nova, prepare_nova_request,
)


def select_bundle(bundle, *, as_of):
    """Keep up to six recent complete article objects, fitting the byte screen.

    The persisted source bundle is untouched. Never truncate article fields or
    invent references. Source-date freshness is separate from export timestamp.
    """
    if as_of.tzinfo is None:
        raise CandidateError('invalid_as_of')
    if (validate_payload(bundle, 'ai_input_bundle')
            or validate_payload(bundle.get('energy_input', {}), 'energy_input')
            or validate_payload(bundle.get('news_summary', {}), 'news_summary')):
        raise CandidateError('input_schema')
    records = bundle['energy_input']['records']
    today = as_of.astimezone(ZoneInfo('Europe/London')).date()
    if not records:
        raise CandidateError('missing_evidence')
    for record in records:
        age_days = (today - dt.date.fromisoformat(record['date'])).days
        if not 0 <= age_days <= 1:
            raise CandidateError('stale_source_date')
    fresh = []
    for article in bundle['news_summary']['articles']:
        stamp = dt.datetime.fromisoformat(article['published_at'].replace('Z', '+00:00'))
        age = (as_of - stamp).total_seconds()
        if 0 <= age <= 168 * 3600:
            fresh.append(article)
    if not fresh:
        raise CandidateError('missing_fresh_news')
    fresh.sort(key=lambda a: (dt.datetime.fromisoformat(a['published_at'].replace('Z', '+00:00')),
                              a['url']), reverse=True)
    candidate = copy.deepcopy(bundle)
    for count in range(min(6, len(fresh)), 0, -1):
        candidate['news_summary']['articles'] = copy.deepcopy(fresh[:count])
        try:
            prepare_nova_request(candidate, as_of=as_of)
        except CandidateError as error:
            if error.code == 'input_budget':
                continue
            raise
        return candidate, {'source_articles': len(bundle['news_summary']['articles']),
                           'fresh_articles': len(fresh), 'model_articles': count}
    raise CandidateError('input_budget')


def invoke_runtime(client, bundle, *, as_of):
    selected, selection = select_bundle(bundle, as_of=as_of)
    result = invoke_nova(client, selected, as_of=as_of)
    return result, selection
