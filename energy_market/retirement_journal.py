"""Local durable evaluation reservations. No provider, credentials or live mode.

Use one fixed journal directory per authorization. Unknown outcomes halt recovery;
changing the directory or deleting state is not an authorized budget reset.
"""
import fcntl
import json
import os
from pathlib import Path
import re

from energy_market.retirement_candidates import CandidateError, MISTRAL_MODEL
from energy_market.retirement_evaluation import (
    Ledger, attempt_prepared, attempt_estimated, MISTRAL_TOKENIZER_VERSION,
    MISTRAL_TOKENIZER_SHA256,
)


def _digest(value):
    return isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value) is not None


def _read_record(line):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('duplicate journal field')
            result[key] = value
        return result
    return json.loads(line, object_pairs_hook=unique)


class EvaluationJournal:
    """Single-writer append/fsync reservations with a pinned accounting policy.

    The directory must already exist. Creation is explicit and exclusive; normal
    reopening never creates a missing journal. A partial/corrupt journal blocks
    work. Reservations are never released, including after a successful result.
    """

    def __init__(self, directory, rates, *, authorization_id, fixture_manifest_sha256,
                 create=False, attempts=48, dollars=None, accounting='exact'):
        from decimal import Decimal
        self.directory = Path(directory)
        if accounting not in {'exact', 'mistral_estimate_v1'}:
            raise ValueError('accounting policy')
        if accounting == 'mistral_estimate_v1' and set(rates) != {MISTRAL_MODEL}:
            raise ValueError('estimated evaluation is direct Mistral 8B only')
        self.accounting = accounting
        if (not isinstance(authorization_id, str) or
                re.fullmatch(r'[A-Za-z0-9_-]{1,80}', authorization_id) is None or
                not _digest(fixture_manifest_sha256)):
            raise ValueError('journal identity')
        self.ledger = Ledger(rates, attempts=attempts,
                             dollars=Decimal('0.50') if dollars is None else dollars)
        self.header = {
            'type': 'header', 'version': 1, 'authorization_id': authorization_id,
            'fixture_manifest_sha256': fixture_manifest_sha256,
            'max_attempts': self.ledger.max_attempts, 'limit_usd': str(self.ledger.limit),
            'rates': {model: [str(rate.input_per_million), str(rate.output_per_million)]
                      for model, rate in sorted(rates.items())},
        }
        if accounting != 'exact':
            self.header['accounting_policy'] = accounting
        self.create = create
        self.lock = self.stream = None
        self.slots = set()
        self.pending = None
        self.pending_estimate = self.pending_model = None

    def __enter__(self):
        try:
            self.lock = os.open(self.directory / 'run.lock', os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            flags = os.O_RDWR | (os.O_CREAT | os.O_EXCL if self.create else 0)
            fd = os.open(self.directory / 'reservations.jsonl', flags, 0o600)
            self.stream = os.fdopen(fd, 'r+', encoding='utf-8')
            if self.create:
                self._append(self.header)
                directory_fd = os.open(self.directory, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            else:
                self._replay()
            return self
        except Exception:
            self.__exit__(None, None, None)
            raise CandidateError('journal_unavailable_or_invalid') from None

    def __exit__(self, *args):
        if self.stream is not None:
            self.stream.close()
            self.stream = None
        if self.lock is not None:
            os.close(self.lock)
            self.lock = None

    def _append(self, record):
        self.stream.seek(0, os.SEEK_END)
        self.stream.write(json.dumps(record, sort_keys=True, allow_nan=False) + '\n')
        self.stream.flush()
        os.fsync(self.stream.fileno())

    def _replay(self):
        lines = self.stream.readlines()
        if not lines or any(not line.endswith('\n') for line in lines):
            raise ValueError('incomplete journal')
        if _read_record(lines[0]) != self.header:
            raise ValueError('authorization/rate/fixture mismatch')
        for line in lines[1:]:
            record = _read_record(line)
            if record.get('type') == 'reserved':
                expected_fields = {
                        'type', 'attempt', 'model', 'request_sha256', 'case_sha256',
                        'repetition', 'reserved_usd'}
                if self.accounting != 'exact':
                    expected_fields |= {'estimated_input_tokens', 'tokenizer_version', 'tokenizer_sha256'}
                    if (type(record.get('estimated_input_tokens')) is not int or
                            not 1 <= record['estimated_input_tokens'] <= 12000 or
                            record.get('tokenizer_version') != MISTRAL_TOKENIZER_VERSION or
                            record.get('tokenizer_sha256') != MISTRAL_TOKENIZER_SHA256):
                        raise ValueError('estimate provenance')
                if self.pending is not None or set(record) != expected_fields:
                    raise ValueError('reservation order/fields')
                slot = self._slot(record['model'], record['case_sha256'], record['repetition'])
                if slot in self.slots or not _digest(record['request_sha256']):
                    raise ValueError('replayed reservation')
                cost = self.ledger.reserve(record['model'], 12000)
                if (type(record['attempt']) is not int or record['attempt'] != self.ledger.attempts or
                        record['reserved_usd'] != str(cost)):
                    raise ValueError('reservation arithmetic')
                self.slots.add(slot)
                self.pending = record['attempt']
                self.pending_estimate = record.get('estimated_input_tokens')
                self.pending_model = record['model']
            elif record.get('type') == 'result':
                allowed_fields = {'type', 'attempt', 'outcome'}
                if self.accounting != 'exact':
                    allowed_fields |= {'estimated_input_tokens', 'input_tokens', 'output_tokens',
                                       'input_estimate_delta', 'usage_cost_usd', 'usage_reconciliation'}
                if (not {'type', 'attempt', 'outcome'} <= set(record) <= allowed_fields or
                        self.pending is None or type(record['attempt']) is not int or
                        record['attempt'] != self.pending or record['outcome'] not in {
                            'validated', 'failed_unknown_or_rejected'}):
                    raise ValueError('result order/fields')
                if self.accounting != 'exact':
                    if (record.get('estimated_input_tokens') != self.pending_estimate or
                            type(record.get('estimated_input_tokens')) is not int):
                        raise ValueError('estimate result binding')
                    usage_fields = {'input_tokens', 'output_tokens', 'input_estimate_delta', 'usage_cost_usd'}
                    present = usage_fields & set(record)
                    if present:
                        if (present != usage_fields or
                                type(record['input_tokens']) is not int or record['input_tokens'] < 0 or
                                type(record['output_tokens']) is not int or record['output_tokens'] < 0 or
                                type(record['input_estimate_delta']) is not int or
                                record['input_estimate_delta'] != record['input_tokens'] - self.pending_estimate or
                                record['usage_cost_usd'] != str(self.ledger.rates[self.pending_model].cost(
                                    record['input_tokens'], record['output_tokens']))):
                            raise ValueError('usage reconciliation arithmetic')
                        within = record['input_tokens'] <= 12000 and record['output_tokens'] <= 1600
                        expected = 'within_reservation' if within else 'reservation_exceeded'
                        if record.get('usage_reconciliation') != expected or (
                                not within and record['outcome'] == 'validated'):
                            raise ValueError('usage reconciliation outcome')
                    elif record.get('usage_reconciliation') != 'unavailable' or record['outcome'] == 'validated':
                        raise ValueError('unknown usage outcome')
                if record['outcome'] != 'validated':
                    self.ledger.halted = True
                self.pending = None
                self.pending_estimate = self.pending_model = None
            else:
                raise ValueError('journal record type')
        if self.pending is not None:
            self.ledger.halted = True

    def _slot(self, model, case_sha256, repetition):
        if (model not in self.ledger.rates or not _digest(case_sha256) or
                type(repetition) is not int or repetition not in (1, 2)):
            raise CandidateError('evaluation_identity')
        return model, case_sha256, repetition

    def attempt(self, request, evidence, dispatch, *, case_sha256, repetition):
        if self.stream is None or self.ledger.halted or self.pending is not None:
            raise CandidateError('evaluation_halted')
        slot = self._slot(request.model, case_sha256, repetition)
        if slot in self.slots:
            raise CandidateError('evaluation_replay')
        written = False

        def durable_dispatch(prepared):
            nonlocal written
            reservation = {
                'type': 'reserved', 'attempt': self.ledger.attempts,
                'model': prepared.model, 'request_sha256': prepared.sha256,
                'case_sha256': case_sha256, 'repetition': repetition,
                'reserved_usd': str(self.ledger.rates[prepared.model].cost(12000, 1600)),
            }
            if self.accounting != 'exact':
                reservation.update(estimated_input_tokens=evidence.input_tokens,
                                   tokenizer_version=evidence.tokenizer_version,
                                   tokenizer_sha256=evidence.tokenizer_sha256)
            self._append(reservation)
            self.pending = self.ledger.attempts
            self.pending_estimate = evidence.input_tokens if self.accounting != 'exact' else None
            self.pending_model = prepared.model
            self.slots.add(slot)
            written = True
            return dispatch(prepared)

        attempt = attempt_prepared if self.accounting == 'exact' else attempt_estimated
        result = attempt(self.ledger, request, evidence, durable_dispatch)
        if not written:
            # Persistence failed after in-memory reservation. Never dispatch or
            # attempt to repair/recreate the file automatically.
            raise CandidateError('journal_write_failed')
        try:
            stored_result = {'type': 'result', 'attempt': result['attempt'], 'outcome': result['outcome']}
            if self.accounting != 'exact':
                stored_result.update({key: result[key] for key in (
                    'estimated_input_tokens', 'input_tokens', 'output_tokens',
                    'input_estimate_delta', 'usage_cost_usd', 'usage_reconciliation') if key in result})
            self._append(stored_result)
        except Exception:
            self.ledger.halted = True
            raise CandidateError('journal_write_failed') from None
        self.pending = None
        self.pending_estimate = self.pending_model = None
        return result
