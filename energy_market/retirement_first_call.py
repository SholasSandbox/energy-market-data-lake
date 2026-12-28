"""One explicitly authorized local evaluation call; never a production route.

Preparation has no credentials or network. Dispatch reserves durably, captures
validated output privately before journal reconciliation, and stops after one
call for human review. No retries, credential discovery, or automatic resume.
"""
from dataclasses import asdict
import datetime as dt
from decimal import Decimal
from functools import partial
import hashlib
import json
import os
from pathlib import Path

from energy_market.ai_orchestration import SCHEMA_DIR
from energy_market.mistral_api import invoke_mistral, prepare_mistral_request
from energy_market.retirement_candidates import CandidateError, MISTRAL_MODEL
from energy_market.retirement_deadline import within_deadline
from energy_market.retirement_evaluation import Rate, require_mistral_estimate
from energy_market.retirement_journal import EvaluationJournal

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / 'tests/fixtures/model_retirement'


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def first_fixture():
    raw = (FIXTURES / 'manifest.json').read_bytes()
    manifest = json.loads(raw)
    entry = manifest['cases'][0]
    if entry['file'] != 'case-01.json' or entry['expected_outcome'] != 'eligible':
        raise CandidateError('fixture_identity')
    fixture = (FIXTURES / entry['file']).read_bytes()
    if digest(fixture) != entry['sha256']:
        raise CandidateError('fixture_changed')
    instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
    bundle = json.loads(fixture)['bundle']
    return digest(raw), entry['sha256'], bundle, instant


def packet(rate, checked_date, estimate):
    """Bind the full first request and schema to refreshed price evidence."""
    dt.date.fromisoformat(checked_date)
    manifest_hash, case_hash, bundle, instant = first_fixture()
    request = prepare_mistral_request(bundle, as_of=instant)
    require_mistral_estimate(request, estimate)
    return {
        'version': 1, 'model': MISTRAL_MODEL,
        'endpoint': 'https://api.mistral.ai/v1/chat/completions',
        'data': 'case-01 only; historical synthetic evidence; no P3 or RSS content',
        'fixture_manifest_sha256': manifest_hash, 'case_sha256': case_hash,
        'request_sha256': request.sha256,
        'schema_sha256': digest((SCHEMA_DIR / 'ai_insight_v1.schema.json').read_bytes()),
        'price_checked_date': checked_date,
        'input_usd_per_million': str(rate.input_per_million),
        'output_usd_per_million': str(rate.output_per_million),
        'estimate': asdict(estimate),
        'reserved_usd': str(rate.cost(12000, 1600)),
        'input_reservation_tokens': 12000, 'max_output_tokens': 1600,
        'calls_authorized_by_execution': 1, 'manual_review': 'required_before_continuation',
    }


def write_private(path, value):
    """Exclusive owner-only creation, file and directory fsync; no overwrite."""
    raw = json.dumps(value, sort_keys=True, allow_nan=False).encode()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    directory_fd = os.open(Path(path).parent, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def previous_evaluation(directory):
    """Verify the closed, manually rejected first attempt; never reset its ledger.

    This bounded follow-up supports one predecessor only. It is not a general
    resumable twenty-call evaluator. The original reservation remains consumed.
    """
    supplied = Path(directory)
    directory = supplied.resolve()
    if (supplied.is_symlink() or directory.is_relative_to(ROOT)
            or not directory.is_dir() or directory.stat().st_mode & 0o077):
        raise CandidateError('previous_run_directory')
    proposal_raw = (directory / 'proposal.json').read_bytes()
    journal_raw = (directory / 'reservations.jsonl').read_bytes()
    review_raw = (directory / 'semantic-review.private.json').read_bytes()
    proposal, review = json.loads(proposal_raw), json.loads(review_raw)
    records = [json.loads(line) for line in journal_raw.decode().splitlines()]
    if (len(records) != 3 or [r.get('type') for r in records] != ['header', 'reserved', 'result']
            or 'previous_run' in proposal
            or review.get('overall_gate') != 'failed_semantic_grounding'
            or review.get('promotion_allowed') is not False
            or review.get('request_sha256') != proposal['request_sha256']
            or records[1].get('request_sha256') != proposal['request_sha256']
            or records[2].get('outcome') != 'validated'
            or review.get('journal_attempt') != 1):
        raise CandidateError('previous_run_not_reviewed')
    header = records[0]
    if set(header['rates']) != {MISTRAL_MODEL} or header['max_attempts'] != 1:
        raise CandidateError('previous_run_identity')
    rate = Rate(*(Decimal(v) for v in header['rates'][MISTRAL_MODEL]))
    with EvaluationJournal(directory, {MISTRAL_MODEL: rate}, create=False,
                           attempts=1, dollars=Decimal(header['limit_usd']),
                           authorization_id=header['authorization_id'],
                           fixture_manifest_sha256=header['fixture_manifest_sha256'],
                           accounting='mistral_estimate_v1') as journal:
        if journal.ledger.halted or journal.pending is not None or journal.ledger.attempts != 1:
            raise CandidateError('previous_run_unreconciled')
        reserved = journal.ledger.reserved
    if proposal['fixture_manifest_sha256'] != first_fixture()[0]:
        raise CandidateError('previous_fixture_changed')
    return {'directory': str(directory), 'proposal_sha256': digest(proposal_raw),
            'journal_sha256': digest(journal_raw), 'review_sha256': digest(review_raw),
            'request_sha256': proposal['request_sha256'],
            'attempts_consumed': 1, 'reserved_usd_consumed': str(reserved)}


def prepare(directory, rate, checked_date, estimate, *, previous_directory=None):
    directory = Path(directory).resolve()
    if directory.is_relative_to(ROOT):
        raise CandidateError('private_directory_must_be_outside_repository')
    proposal = packet(rate, checked_date, estimate)
    if previous_directory is not None:
        previous = previous_evaluation(previous_directory)
        if (previous['request_sha256'] == proposal['request_sha256']
                or Decimal(previous['reserved_usd_consumed']) + rate.cost(12000, 1600) > Decimal('.50')):
            raise CandidateError('retest_request_or_budget')
        proposal['previous_run'] = previous
    directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    write_private(directory / 'proposal.json', proposal)
    return proposal


def run_first(directory, *, estimate, authorization_id, privacy_review_ref,
              accept_global_processing=False, authorize_paid_call=False,
              operation=None, supervise=within_deadline):
    """Caller supplies a reviewed proposal, explicit approval and optional fake op.

    The CLI's real operation reads only the explicitly named process variable.
    Privacy review is an owner-recorded reference, not inferred from this flag.
    """
    supplied_directory = Path(directory)
    directory = supplied_directory.resolve()
    if (directory.is_relative_to(ROOT) or supplied_directory.is_symlink()
            or not directory.is_dir() or directory.stat().st_mode & 0o077):
        raise CandidateError('private_directory')
    if (not authorize_paid_call or not accept_global_processing
            or not isinstance(privacy_review_ref, str) or not privacy_review_ref.strip()):
        raise CandidateError('explicit_approval_required')
    proposal = json.loads((directory / 'proposal.json').read_text())
    rate = Rate(Decimal(proposal['input_usd_per_million']),
                Decimal(proposal['output_usd_per_million']))
    today = dt.datetime.now(dt.UTC).date()
    age = (today - dt.date.fromisoformat(proposal['price_checked_date'])).days
    expected = packet(rate, proposal['price_checked_date'], estimate)
    if 'previous_run' in proposal:
        expected['previous_run'] = previous_evaluation(proposal['previous_run']['directory'])
        if (expected['previous_run']['request_sha256'] == expected['request_sha256']
                or Decimal(expected['previous_run']['reserved_usd_consumed']) + rate.cost(12000, 1600) > Decimal('.50')):
            raise CandidateError('retest_request_or_budget')
    if not 0 <= age <= 7 or proposal != expected:
        raise CandidateError('proposal_changed_or_expired')
    if operation is None:
        raise CandidateError('operation_required')
    manifest_hash, case_hash, bundle, instant = first_fixture()
    request = prepare_mistral_request(bundle, as_of=instant)
    # Exclusive creation prevents a second call or budget reset in this directory.
    with EvaluationJournal(directory, {MISTRAL_MODEL: rate}, create=True,
                           attempts=1, authorization_id=authorization_id,
                           fixture_manifest_sha256=manifest_hash,
                           accounting='mistral_estimate_v1') as journal:
        if 'previous_run' in proposal:
            # Exclusive predecessor claim blocks competing retests in other
            # directories too. A crash retains the claim for manual diagnosis.
            write_private(Path(proposal['previous_run']['directory']) / 'followup-claim.private.json',
                          {'authorization_id': authorization_id,
                           'directory': str(directory), 'request_sha256': request.sha256})
        def dispatch(prepared):
            result = supervise(operation)
            capture = {
                'authorization_id': authorization_id, 'privacy_review_ref': privacy_review_ref,
                'request_sha256': prepared.sha256, 'case_sha256': case_hash,
                'journal_attempt': journal.ledger.attempts, 'result': asdict(result),
            }
            # A capture failure becomes a rejected/unknown journal result and halts.
            write_private(directory / 'validated-output.private.json', capture)
            return result
        record = journal.attempt(request, estimate, dispatch,
                                 case_sha256=case_hash, repetition=1)
    return record


def live_operation(variable_name):
    """Read a named existing variable only; never persist it or put it in argv."""
    import re
    if not re.fullmatch(r'[A-Z][A-Z0-9_]*', variable_name):
        raise CandidateError('credential_variable_name')
    key = os.environ.get(variable_name)
    if not key:
        raise CandidateError('credential_unavailable')
    _, _, bundle, instant = first_fixture()
    return partial(invoke_mistral, bundle, api_key=key, as_of=instant,
                   prepared_request=prepare_mistral_request(bundle, as_of=instant))
