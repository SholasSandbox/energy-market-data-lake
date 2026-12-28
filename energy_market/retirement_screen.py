"""Complete the fixed synthetic screen after the corrected first-case retest.

Twenty corrected outputs plus the original failed diagnostic consume 21 paid
attempts. Every earlier reservation remains counted. No production integration.
"""
import datetime as dt
from decimal import Decimal
from functools import partial
import json
from pathlib import Path

from energy_market.mistral_api import invoke_mistral, prepare_mistral_request
from energy_market.retirement_candidates import CandidateError, MISTRAL_MODEL
from energy_market.retirement_deadline import within_deadline
from energy_market.retirement_evaluation import Rate
from energy_market.retirement_first_call import (
    FIXTURES, ROOT, digest, first_fixture, previous_evaluation, write_private,
)
from energy_market.retirement_journal import EvaluationJournal

RATE = Rate(Decimal('.15'), Decimal('.15'))


def prior_runs(first_directory, retest_directory):
    first = previous_evaluation(first_directory)
    directory = Path(retest_directory).resolve()
    if directory.is_relative_to(ROOT) or directory.stat().st_mode & 0o077:
        raise CandidateError('private_directory')
    raw = {name: (directory / name).read_bytes() for name in
           ['proposal.json', 'reservations.jsonl', 'semantic-review.private.json']}
    proposal = json.loads(raw['proposal.json'])
    review = json.loads(raw['semantic-review.private.json'])
    records = [json.loads(s) for s in raw['reservations.jsonl'].decode().splitlines()]
    if (proposal.get('previous_run') != first or review.get('overall_gate') != 'passed'
            or review.get('request_sha256') != proposal['request_sha256']
            or review.get('journal_attempt') != 1 or len(records) != 3):
        raise CandidateError('previous_review_or_identity')
    header = records[0]
    rates = {MISTRAL_MODEL: Rate(*(Decimal(v) for v in header['rates'][MISTRAL_MODEL]))}
    with EvaluationJournal(directory, rates, attempts=1,
                           authorization_id=header['authorization_id'],
                           fixture_manifest_sha256=header['fixture_manifest_sha256'],
                           accounting='mistral_estimate_v1') as journal:
        if journal.ledger.halted or journal.ledger.attempts != 1:
            raise CandidateError('previous_unreconciled')
        reserved = journal.ledger.reserved + Decimal(first['reserved_usd_consumed'])
    return {'first': first, 'retest_directory': str(directory),
            'retest_hashes': {name: digest(data) for name, data in raw.items()},
            'prior_attempts': 2, 'prior_reserved_usd': str(reserved),
            'corrected_case01_repetition1_request_sha256': proposal['request_sha256']}


def cases():
    manifest = json.loads((FIXTURES / 'manifest.json').read_text())
    instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
    eligible, blocked = [], []
    for entry in manifest['cases']:
        raw = (FIXTURES / entry['file']).read_bytes()
        if digest(raw) != entry['sha256']:
            raise CandidateError('fixture_changed')
        bundle = json.loads(raw)['bundle']
        try:
            request = prepare_mistral_request(bundle, as_of=instant)
        except CandidateError as error:
            if error.code != entry['expected_outcome']:
                raise
            blocked.append({'case': entry['file'], 'reason': error.code})
        else:
            if entry['expected_outcome'] != 'eligible':
                raise CandidateError('unsafe_fixture_eligible')
            for repetition in (1, 2):
                if entry['file'] == 'case-01.json' and repetition == 1:
                    continue  # Already passed in the explicitly reviewed retest.
                eligible.append((entry, repetition, bundle, instant, request))
    if len(eligible) != 19 or len(blocked) != 2:
        raise CandidateError('screen_inventory')
    return eligible, blocked


def make_proposal(first_directory, retest_directory, estimate_request):
    prior = prior_runs(first_directory, retest_directory)
    plan, blocked = cases()
    first_request = prepare_mistral_request(first_fixture()[2], as_of=first_fixture()[3])
    if first_request.sha256 != prior['corrected_case01_repetition1_request_sha256']:
        raise CandidateError('candidate_changed')
    reservations = RATE.cost(12000, 1600) * 19 + Decimal(prior['prior_reserved_usd'])
    if reservations > Decimal('.50'):
        raise CandidateError('evaluation_budget')
    return {'version': 1, 'model': MISTRAL_MODEL,
            'price_checked_date': '2026-12-22', 'rates_usd_per_million': ['0.15', '0.15'],
            'fixture_manifest_sha256': first_fixture()[0], 'prior_runs': prior,
            'new_attempts': 19, 'all_paid_attempts_including_failed_diagnostic': 21,
            'total_reserved_usd': str(reservations), 'application_ceiling_usd': '0.50',
            'monthly_ceiling_gbp_including_fees': '5.00',
            'owner_scope': 'Run paid retests and complete migration today; 21 total attempts explicitly disclosed before dispatch.',
            'blocked_locally': blocked,
            'slots': [{'case': e['file'], 'case_sha256': e['sha256'], 'repetition': rep,
                       'request_sha256': req.sha256, 'estimate': estimate_request(req).__dict__}
                      for e, rep, bundle, instant, req in plan]}


def prepare(directory, first_directory, retest_directory, estimate_request):
    proposal = make_proposal(first_directory, retest_directory, estimate_request)
    directory = Path(directory).resolve()
    if directory.is_relative_to(ROOT):
        raise CandidateError('private_directory')
    directory.mkdir(mode=0o700, exist_ok=False)
    write_private(directory / 'proposal.json', proposal)
    return proposal


def run_chunk(directory, *, authorization_id, api_key, estimate_request,
              max_calls=3, supervise=within_deadline, operation_factory=None):
    """At most three calls, then require private manual reviews before reopening."""
    directory = Path(directory).resolve()
    if directory.is_relative_to(ROOT) or directory.stat().st_mode & 0o077:
        raise CandidateError('private_directory')
    if type(max_calls) is not int or not 1 <= max_calls <= 3:
        raise CandidateError('chunk_size')
    proposal = json.loads((directory / 'proposal.json').read_text())
    prior = proposal['prior_runs']
    expected = make_proposal(prior['first']['directory'], prior['retest_directory'], estimate_request)
    if proposal != expected:
        raise CandidateError('screen_proposal_changed')
    age = (dt.datetime.now(dt.UTC).date() - dt.date.fromisoformat(proposal['price_checked_date'])).days
    if not 0 <= age <= 7:
        raise CandidateError('price_expired')
    creating = not (directory / 'reservations.jsonl').exists()
    allowance = Decimal('.50') - Decimal(prior['prior_reserved_usd'])
    plan, _ = cases()
    records = []
    with EvaluationJournal(directory, {MISTRAL_MODEL: RATE}, create=creating,
                           attempts=19, dollars=allowance,
                           authorization_id=authorization_id,
                           fixture_manifest_sha256=proposal['fixture_manifest_sha256'],
                           accounting='mistral_estimate_v1') as journal:
        if creating:
            write_private(Path(prior['retest_directory']) / 'screen-claim.private.json',
                          {'directory': str(directory), 'authorization_id': authorization_id})
        claim = json.loads((Path(prior['retest_directory']) / 'screen-claim.private.json').read_text())
        if claim != {'directory': str(directory), 'authorization_id': authorization_id}:
            raise CandidateError('screen_claim')
        # Prior chunk results must be reviewed before spending on another chunk.
        for index in range(1, journal.ledger.attempts + 1):
            review = json.loads((directory / f'review-{index:02d}.private.json').read_text())
            if review.get('attempt') != index or review.get('overall_gate') != 'passed':
                raise CandidateError('manual_review_required')
        for _ in range(min(max_calls, 19 - journal.ledger.attempts)):
            index = journal.ledger.attempts
            entry, repetition, bundle, instant, request = plan[index]
            estimate = estimate_request(request)
            operation = (operation_factory(bundle, instant, request) if operation_factory else
                         partial(invoke_mistral, bundle, api_key=api_key, as_of=instant,
                                 prepared_request=request))
            def dispatch(prepared):
                from dataclasses import asdict
                result = supervise(operation)
                write_private(directory / f'output-{index+1:02d}.private.json',
                              {'attempt': index + 1, 'case': entry['file'],
                               'repetition': repetition, 'request_sha256': request.sha256,
                               'result': asdict(result)})
                return result
            record = journal.attempt(request, estimate, dispatch,
                                     case_sha256=entry['sha256'], repetition=repetition)
            record.update(case=entry['file'], repetition=repetition)
            records.append(record)
            if record['outcome'] != 'validated':
                break
    return records
