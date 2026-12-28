#!/usr/bin/env python3
"""Offline durable spend and interruption checks; never calls a provider."""
import datetime as dt
from decimal import Decimal
import json
import multiprocessing
from pathlib import Path
import socket
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.retirement_candidates import (
    CandidateError, CandidateResult, MISTRAL_MODEL, NOVA_MODEL, prepare_nova_request,
)
from energy_market.retirement_deadline import within_deadline
from energy_market.retirement_evaluation import Rate, TokenEvidence
from energy_market.retirement_journal import EvaluationJournal


def fake_result():
    return CandidateResult({}, NOVA_MODEL, 'end_turn', 2000, 200, 0.01)


def fake_trickling_result():
    # Simulate regular socket activity that defeats a per-read timeout.
    for _ in range(100):
        time.sleep(0.05)
    return fake_result()


def fake_failure():
    raise RuntimeError('sensitive-provider-body')


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        blocker = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        blocker.start()
        self.addCleanup(blocker.stop)
        self.temp = tempfile.TemporaryDirectory(prefix='retirement-journal-test-')
        self.addCleanup(self.temp.cleanup)
        directory = ROOT / 'tests/fixtures/model_retirement'
        manifest = json.loads((directory / 'manifest.json').read_text())
        bundle = json.loads((directory / 'case-01.json').read_text())['bundle']
        instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
        self.request = prepare_nova_request(bundle, as_of=instant)
        self.evidence = TokenEvidence(NOVA_MODEL, self.request.sha256, 2000,
                                      'validated_full_request_tokenizer', True,
                                      'synthetic-test-counter', 'offline')
        self.rates = {m: Rate(Decimal('0.165'), Decimal('0.165')) for m in (NOVA_MODEL, MISTRAL_MODEL)}
        self.case = 'a' * 64

    def journal(self, **kwargs):
        return EvaluationJournal(self.temp.name, self.rates,
                                 authorization_id='offline-test-only',
                                 fixture_manifest_sha256='b' * 64, **kwargs)

    def attempt(self, journal, dispatch=lambda r: fake_result(), repetition=1):
        return journal.attempt(self.request, self.evidence, dispatch,
                               case_sha256=self.case, repetition=repetition)

    def test_reservation_readable_before_dispatch_and_retained_after_restart(self):
        def check_before_dispatch(request):
            lines = (Path(self.temp.name) / 'reservations.jsonl').read_text().splitlines()
            self.assertEqual(json.loads(lines[-1])['type'], 'reserved')
            self.assertEqual(json.loads(lines[-1])['request_sha256'], request.sha256)
            return fake_result()
        with self.journal(create=True) as journal:
            result = self.attempt(journal, check_before_dispatch)
            self.assertEqual(result['outcome'], 'validated')
            reservation = journal.ledger.reserved
        with self.journal() as journal:
            self.assertEqual(journal.ledger.attempts, 1)
            self.assertEqual(journal.ledger.reserved, reservation)
            self.assertFalse(journal.ledger.halted)
            with self.assertRaises(CandidateError):
                self.attempt(journal)  # Same case/model/repetition cannot replay.
            self.attempt(journal, repetition=2)
            self.assertEqual(journal.ledger.reserved, reservation * 2)

    def test_unknown_crash_is_not_replayed_after_restart(self):
        def interrupted(request):
            raise KeyboardInterrupt()
        with self.journal(create=True) as journal:
            with self.assertRaises(KeyboardInterrupt):
                self.attempt(journal, interrupted)
            with self.assertRaises(CandidateError):
                self.attempt(journal, repetition=2)
        with self.journal() as journal:
            self.assertTrue(journal.ledger.halted)
            self.assertEqual(journal.ledger.attempts, 1)
            self.assertGreater(journal.ledger.reserved, 0)
            dispatch = Mock()
            with self.assertRaises(CandidateError):
                self.attempt(journal, dispatch, repetition=2)
            dispatch.assert_not_called()

    def test_provider_failure_retains_reservation_and_sanitizes_journal(self):
        def fail(request):
            raise RuntimeError('sensitive-provider-body')
        with self.journal(create=True) as journal:
            result = self.attempt(journal, fail)
            self.assertEqual(result['outcome'], 'failed_unknown_or_rejected')
        text = (Path(self.temp.name) / 'reservations.jsonl').read_text()
        self.assertNotIn('sensitive', text)
        self.assertNotIn('messages', text)
        with self.journal() as journal:
            self.assertTrue(journal.ledger.halted)
            self.assertGreater(journal.ledger.reserved, 0)

    def test_persistence_failure_blocks_dispatch(self):
        with self.journal(create=True) as journal:
            dispatch = Mock()
            with patch('energy_market.retirement_journal.os.fsync', side_effect=OSError('disk failed')):
                with self.assertRaises(CandidateError):
                    self.attempt(journal, dispatch)
            dispatch.assert_not_called()
            self.assertTrue(journal.ledger.halted)

    def test_lock_contention_recreation_and_missing_state_fail_closed(self):
        with self.assertRaises(CandidateError):
            with self.journal():
                self.fail('missing journal reopened')
        with self.journal(create=True):
            with self.assertRaises(CandidateError):
                with self.journal():
                    self.fail('second writer acquired lock')
        with self.assertRaises(CandidateError):
            with self.journal(create=True):
                self.fail('journal was replaced')
        with self.journal() as journal:
            self.assertEqual(journal.ledger.attempts, 0)

    def test_partial_or_changed_journal_is_rejected(self):
        with self.journal(create=True):
            pass
        path = Path(self.temp.name) / 'reservations.jsonl'
        original = path.read_text()
        for changed in (original + '{"type":', '',
                        original.replace('"version": 1', '"version": 1, "version": 1'),
                        original.replace('offline-test-only', 'another-envelope')):
            path.write_text(changed)
            with self.assertRaises(CandidateError):
                with self.journal():
                    self.fail('invalid state accepted')
        path.write_text(original)
        with self.assertRaises(CandidateError):
            with self.journal(attempts=47):
                self.fail('budget policy changed on reopen')

    def test_attempt_limit_is_aggregate_across_restart(self):
        with self.journal(create=True, attempts=1) as journal:
            self.attempt(journal)
        with self.journal(attempts=1) as journal:
            dispatch = Mock()
            with self.assertRaises(CandidateError):
                self.attempt(journal, dispatch, repetition=2)
            dispatch.assert_not_called()
            self.assertEqual(journal.ledger.attempts, 1)

    def test_deadline_success_and_sanitized_failure(self):
        self.assertEqual(within_deadline(fake_result, seconds=5), fake_result())
        with self.assertRaises(CandidateError) as caught:
            within_deadline(fake_failure, seconds=5)
        self.assertEqual(str(caught.exception), 'candidate failure: worker_failed')

    def test_wall_clock_terminates_trickling_worker_and_preserves_budget(self):
        before_children = {c.pid for c in multiprocessing.active_children()}
        started = time.monotonic()
        with self.journal(create=True) as journal:
            result = self.attempt(journal, lambda r: within_deadline(fake_trickling_result, seconds=0.2))
            self.assertEqual(result['outcome'], 'failed_unknown_or_rejected')
            self.assertTrue(journal.ledger.halted)
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual({c.pid for c in multiprocessing.active_children()}, before_children)
        with self.journal() as journal:
            self.assertTrue(journal.ledger.halted)
            self.assertEqual(journal.ledger.attempts, 1)

    def test_invalid_deadline_never_starts_worker(self):
        for value in (True, 0, -1, 61, float('nan'), float('inf')):
            with self.assertRaises(ValueError):
                within_deadline(fake_result, seconds=value)


if __name__ == '__main__':
    unittest.main()
