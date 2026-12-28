#!/usr/bin/env python3
"""Offline first-call capture/recovery checks; no credentials or network."""
from dataclasses import replace
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import prepare_mistral_request
from energy_market.retirement_candidates import CandidateError, CandidateResult, MISTRAL_MODEL
from energy_market.retirement_evaluation import (
    Rate, TokenEstimate, MISTRAL_TOKENIZER_SHA256, MISTRAL_TOKENIZER_VERSION,
)
from energy_market.retirement_first_call import first_fixture, prepare, run_first, write_private


class FirstCallTests(unittest.TestCase):
    def setUp(self):
        blocker = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        blocker.start()
        self.addCleanup(blocker.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name) / 'private-run'
        _, _, self.bundle, instant = first_fixture()
        self.request = prepare_mistral_request(self.bundle, as_of=instant)
        self.estimate = TokenEstimate(MISTRAL_MODEL, self.request.sha256, 2000,
                                      MISTRAL_TOKENIZER_VERSION, MISTRAL_TOKENIZER_SHA256)
        self.rate = Rate(Decimal('.15'), Decimal('.15'))
        self.proposal = prepare(self.directory, self.rate,
                                dt.datetime.now(dt.UTC).date().isoformat(), self.estimate)
        fixture = json.loads((ROOT / 'tests/fixtures/model_retirement/case-01.json').read_text())
        self.result = CandidateResult(fixture['expected_output'], MISTRAL_MODEL,
                                      'stop', 2100, 200, .01)

    def run_call(self, **overrides):
        options = dict(estimate=self.estimate, authorization_id='offline-test',
                       privacy_review_ref='offline-synthetic-review',
                       accept_global_processing=True, authorize_paid_call=True,
                       operation=lambda: self.result, supervise=lambda op: op())
        options.update(overrides)
        return run_first(self.directory, **options)

    def test_reservation_precedes_dispatch_and_capture_is_private(self):
        def operation():
            records = [json.loads(s) for s in (self.directory / 'reservations.jsonl').read_text().splitlines()]
            self.assertEqual(records[-1]['type'], 'reserved')
            return self.result
        record = self.run_call(operation=operation)
        self.assertEqual(record['outcome'], 'validated')
        self.assertEqual(Decimal(record['reserved_usd']), Decimal('.00204'))
        capture = self.directory / 'validated-output.private.json'
        value = json.loads(capture.read_text())
        self.assertEqual(value['request_sha256'], self.request.sha256)
        self.assertEqual(value['journal_attempt'], 1)
        self.assertEqual(capture.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.directory.stat().st_mode & 0o777, 0o700)
        self.assertNotIn('payload', record)
        self.assertEqual(record['manual_numeric_review'], 'pending')

    def test_second_call_never_dispatches(self):
        self.run_call()
        operation = Mock(return_value=self.result)
        with self.assertRaises(CandidateError):
            self.run_call(operation=operation)
        operation.assert_not_called()

    def test_explicit_approval_required(self):
        for override in [dict(authorize_paid_call=False), dict(accept_global_processing=False),
                         dict(privacy_review_ref='')]:
            with self.assertRaises(CandidateError):
                self.run_call(**override)
        self.assertFalse((self.directory / 'reservations.jsonl').exists())

    def test_changed_request_binding_blocks_before_dispatch(self):
        with self.assertRaises(CandidateError):
            self.run_call(estimate=replace(self.estimate, request_sha256='a' * 64))
        self.assertFalse((self.directory / 'reservations.jsonl').exists())

    def test_capture_failure_halts_and_keeps_reservation(self):
        with patch('energy_market.retirement_first_call.write_private', side_effect=OSError('sensitive-text')):
            record = self.run_call()
        self.assertEqual(record['outcome'], 'failed_unknown_or_rejected')
        journal = (self.directory / 'reservations.jsonl').read_text()
        self.assertNotIn('sensitive-text', journal)
        self.assertIn('reserved', journal)
        with self.assertRaises(CandidateError):
            self.run_call()

    def test_interruption_leaves_unknown_outcome_and_no_resume(self):
        def interrupt():
            raise KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.run_call(operation=interrupt)
        lines = (self.directory / 'reservations.jsonl').read_text().splitlines()
        self.assertEqual(json.loads(lines[-1])['type'], 'reserved')
        with self.assertRaises(CandidateError):
            self.run_call()

    def test_deadline_failure_redacted_without_retry(self):
        supervisor = Mock(side_effect=CandidateError('deadline'))
        record = self.run_call(supervise=supervisor)
        self.assertEqual(supervisor.call_count, 1)
        self.assertEqual(record['outcome'], 'failed_unknown_or_rejected')

    def test_repository_output_refused(self):
        with self.assertRaises(CandidateError):
            prepare(ROOT / 'private-first-call', self.rate,
                    dt.datetime.now(dt.UTC).date().isoformat(), self.estimate)

    def test_stale_prices_block_before_dispatch(self):
        proposal = dict(self.proposal, price_checked_date='2020-01-01')
        (self.directory / 'proposal.json').write_text(json.dumps(proposal))
        with self.assertRaises(CandidateError):
            self.run_call()
        self.assertFalse((self.directory / 'reservations.jsonl').exists())

    def test_non_private_directory_blocks_before_dispatch(self):
        self.directory.chmod(0o755)
        with self.assertRaises(CandidateError):
            self.run_call()
        self.assertFalse((self.directory / 'reservations.jsonl').exists())

    def reviewed_predecessor(self):
        self.run_call()
        write_private(self.directory / 'semantic-review.private.json', {
            'overall_gate': 'failed_semantic_grounding', 'promotion_allowed': False,
            'request_sha256': self.request.sha256, 'journal_attempt': 1,
        })

    def changed_request(self):
        request = prepare_mistral_request(self.bundle, as_of=first_fixture()[3])
        return replace(self.estimate, request_sha256=request.sha256)

    def test_retest_requires_review_and_changed_request(self):
        self.run_call()
        following = Path(self.temp.name) / 'retest'
        today = dt.datetime.now(dt.UTC).date().isoformat()
        with self.assertRaises(FileNotFoundError):
            prepare(following, self.rate, today, self.estimate,
                    previous_directory=self.directory)
        write_private(self.directory / 'semantic-review.private.json', {
            'overall_gate': 'failed_semantic_grounding', 'promotion_allowed': False,
            'request_sha256': self.request.sha256, 'journal_attempt': 1,
        })
        with self.assertRaises(CandidateError):
            prepare(following, self.rate, today, self.estimate,
                    previous_directory=self.directory)
        self.assertFalse(following.exists())

    def test_retest_retains_prior_spend_and_blocks_competing_directory(self):
        from energy_market.retirement_candidates import EVIDENCE_SUFFICIENCY_POLICY
        self.reviewed_predecessor()
        before = (self.directory / 'reservations.jsonl').read_bytes()
        today = dt.datetime.now(dt.UTC).date().isoformat()
        # Simulate a new candidate prompt while preserving frozen fixture data.
        with patch('energy_market.retirement_candidates.EVIDENCE_SUFFICIENCY_POLICY',
                   EVIDENCE_SUFFICIENCY_POLICY + '\nOffline test revision.'):
            estimate = self.changed_request()
            following, competitor = (Path(self.temp.name) / name for name in ['retest', 'competing-retest'])
            proposal = prepare(following, self.rate, today, estimate,
                               previous_directory=self.directory)
            prepare(competitor, self.rate, today, estimate, previous_directory=self.directory)
            self.assertEqual(proposal['previous_run']['attempts_consumed'], 1)
            self.assertEqual(Decimal(proposal['previous_run']['reserved_usd_consumed']) +
                             Decimal(proposal['reserved_usd']), Decimal('.00408'))
            options = dict(estimate=estimate, authorization_id='offline-followup',
                           privacy_review_ref='offline-review', accept_global_processing=True,
                           authorize_paid_call=True, supervise=lambda op: op())
            record = run_first(following, operation=lambda: self.result, **options)
            self.assertEqual(record['outcome'], 'validated')
            operation = Mock(return_value=self.result)
            with self.assertRaises(FileExistsError):
                run_first(competitor, operation=operation, **options)
            operation.assert_not_called()
        self.assertEqual((self.directory / 'reservations.jsonl').read_bytes(), before)

    def test_tampered_predecessor_blocks_retest(self):
        self.reviewed_predecessor()
        journal = self.directory / 'reservations.jsonl'
        journal.write_text(journal.read_text().replace('0.00204', '0.00001'))
        with self.assertRaises(CandidateError):
            prepare(Path(self.temp.name) / 'retest', self.rate,
                    dt.datetime.now(dt.UTC).date().isoformat(), self.estimate,
                    previous_directory=self.directory)


if __name__ == '__main__':
    unittest.main()
