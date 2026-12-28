#!/usr/bin/env python3
"""Offline direct-8B rehearsal using real local estimates and fake model responses.

No live flag, credential discovery, HTTP client or publication. A future paid
evaluation needs its separate authorization and provider-access/privacy preflight.
"""
import argparse
from dataclasses import dataclass, replace
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import invoke_mistral, prepare_mistral_request
from energy_market.mistral_tokenizer import load_mistral_tokenizer, estimate_mistral_request
from energy_market.retirement_candidates import CandidateError, CandidateResult, MISTRAL_MODEL
from energy_market.retirement_deadline import within_deadline
from energy_market.retirement_evaluation import Ledger, Rate, attempt_estimated
from energy_market.retirement_journal import EvaluationJournal

FIXTURES = ROOT / 'tests/fixtures/model_retirement'
# Published direct/global reference price. Reconfirm before separately authorized
# execution; fake returned usage below is not a provider usage measurement.
RATES = {MISTRAL_MODEL: Rate(Decimal('0.15'), Decimal('0.15'))}


@dataclass
class SyntheticOperation:
    bundle: dict
    request: object
    as_of: dt.datetime
    expected_output: dict
    fake_input_tokens: int

    def __call__(self):
        def transport(body, key):
            if body != self.request.body:
                raise AssertionError('prepared request changed')
            return 200, json.dumps({
                'model': MISTRAL_MODEL,
                'choices': [{'finish_reason': 'stop',
                             'message': {'content': json.dumps(self.expected_output)}}],
                'usage': {'prompt_tokens': self.fake_input_tokens, 'completion_tokens': 200},
            }).encode()
        # Spawned processes also forbid socket connections; no actual HTTP path.
        with patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden')):
            return invoke_mistral(self.bundle, api_key='offline-placeholder', as_of=self.as_of,
                                  prepared_request=self.request, transport=transport)


def rehearse(tokenizer_path):
    tokenizer = load_mistral_tokenizer(tokenizer_path)
    raw_manifest = (FIXTURES / 'manifest.json').read_bytes()
    manifest = json.loads(raw_manifest)
    if len(manifest['cases']) != 12 or len({e['file'] for e in manifest['cases']}) != 12:
        raise ValueError('fixture inventory')
    instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
    records = []
    with tempfile.TemporaryDirectory(prefix='mistral-estimated-rehearsal-') as directory:
        with EvaluationJournal(directory, RATES, create=True, attempts=20,
                               authorization_id='offline-synthetic-not-paid',
                               fixture_manifest_sha256=hashlib.sha256(raw_manifest).hexdigest(),
                               accounting='mistral_estimate_v1') as journal:
            for entry in manifest['cases']:
                if Path(entry['file']).name != entry['file']:
                    raise ValueError('fixture path')
                raw = (FIXTURES / entry['file']).read_bytes()
                if hashlib.sha256(raw).hexdigest() != entry['sha256']:
                    raise ValueError('fixture changed')
                case = json.loads(raw)
                for repetition in (1, 2):
                    identity = {'case_sha256': entry['sha256'], 'repetition': repetition}
                    try:
                        request = prepare_mistral_request(case['bundle'], as_of=instant)
                    except CandidateError as error:
                        if error.code != entry['expected_outcome']:
                            raise ValueError('unexpected fixture rejection') from None
                        records.append(dict(identity, outcome=error.code))
                        continue
                    if entry['expected_outcome'] != 'eligible':
                        raise ValueError('unsafe fixture was eligible')
                    estimate = estimate_mistral_request(tokenizer, request)
                    # Deliberately differs from the real local count: prove that
                    # returned usage is reconciled without pretending exactness.
                    operation = SyntheticOperation(case['bundle'], request, instant,
                                                   case['expected_output'], estimate.input_tokens + 100)
                    record = journal.attempt(request, estimate,
                                             lambda prepared: within_deadline(operation),
                                             case_sha256=entry['sha256'], repetition=repetition)
                    records.append(dict(identity, **record))
                    if journal.ledger.halted:
                        raise ValueError('offline estimated rehearsal halted')
            return {
                'mode': 'offline_synthetic', 'model': MISTRAL_MODEL,
                'token_accounting': 'official_local_chat_estimate',
                'hosted_schema_accounting_verified': False,
                'returned_usage': 'synthetic_local_estimate_plus_100_input_and_200_output',
                'rates_usd_per_million': {'input': '0.15', 'output': '0.15'},
                'rate_basis': 'published_direct_global_reference_reconfirm_before_paid_use',
                'attempts': journal.ledger.attempts, 'reserved_usd': str(journal.ledger.reserved),
                'estimated_total_at_output_cap_usd': str(sum(
                    (Decimal(r['estimated_cost_at_output_cap_usd']) for r in records
                     if 'estimated_cost_at_output_cap_usd' in r), Decimal(0))),
                'paid_execution': 'not_authorized', 'model_quality': 'unmeasured', 'records': records,
            }


class EstimatedEvaluationTests(unittest.TestCase):
    tokenizer_path = None

    @classmethod
    def setUpClass(cls):
        cls.tokenizer = load_mistral_tokenizer(cls.tokenizer_path)
        manifest = json.loads((FIXTURES / 'manifest.json').read_text())
        instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
        bundle = json.loads((FIXTURES / 'case-01.json').read_text())['bundle']
        cls.request = prepare_mistral_request(bundle, as_of=instant)
        cls.estimate = estimate_mistral_request(cls.tokenizer, cls.request)

    def setUp(self):
        blocker = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        blocker.start()
        self.addCleanup(blocker.stop)

    def test_real_estimate_and_usage_difference_keep_full_reservation(self):
        self.assertEqual(self.estimate.input_tokens, 1611)
        ledger = Ledger(RATES, attempts=20)
        result = CandidateResult({}, MISTRAL_MODEL, 'stop', 1600, 200, 1)
        record = attempt_estimated(ledger, self.request, self.estimate, lambda r: result)
        self.assertEqual(record['outcome'], 'validated')
        self.assertEqual(record['input_estimate_delta'], -11)
        self.assertEqual(record['first_usage_reconciliation'], 'within_reservation')
        self.assertEqual(record['usage_cost_usd'], '0.00027')
        self.assertEqual(ledger.reserved, Decimal('0.00204'))

    def test_estimate_bound_to_request_model_and_tokenizer_before_spend(self):
        for estimate in (None, replace(self.estimate, request_sha256='a' * 64),
                         replace(self.estimate, model='ministral-3b-2512'),
                         replace(self.estimate, input_tokens=True),
                         replace(self.estimate, input_tokens=12001),
                         replace(self.estimate, tokenizer_sha256='a' * 64),
                         replace(self.estimate, tokenizer_version='unreviewed')):
            ledger, dispatch = Ledger(RATES), Mock()
            with self.assertRaises(CandidateError):
                attempt_estimated(ledger, self.request, estimate, dispatch)
            self.assertEqual(ledger.attempts, 0)
            dispatch.assert_not_called()

    def test_usage_above_reservation_halts_and_reports_known_cost(self):
        for input_tokens, output_tokens in ((12001, 200), (1500, 1601)):
            ledger = Ledger(RATES)
            result = CandidateResult({}, MISTRAL_MODEL, 'stop', input_tokens, output_tokens, 1)
            record = attempt_estimated(ledger, self.request, self.estimate, lambda r: result)
            self.assertTrue(ledger.halted)
            self.assertEqual(record['usage_reconciliation'], 'reservation_exceeded')
            self.assertEqual(record['outcome'], 'failed_unknown_or_rejected')
            self.assertEqual(Decimal(record['usage_cost_usd']), RATES[MISTRAL_MODEL].cost(input_tokens, output_tokens))
            with self.assertRaises(CandidateError):
                attempt_estimated(ledger, self.request, self.estimate, lambda r: self.fail('second dispatch'))

    def test_unknown_usage_retains_reservation_without_reconciliation_claim(self):
        ledger = Ledger(RATES)
        def fail(request):
            raise TimeoutError('sensitive-provider-body')
        record = attempt_estimated(ledger, self.request, self.estimate, fail)
        self.assertTrue(ledger.halted)
        self.assertEqual(record['usage_reconciliation'], 'unavailable')
        self.assertNotIn('sensitive', json.dumps(record))
        self.assertEqual(ledger.reserved, Decimal('0.00204'))

    def test_journal_pins_policy_and_persists_estimate_usage_and_reservation(self):
        with tempfile.TemporaryDirectory() as directory:
            args = dict(authorization_id='offline-only', fixture_manifest_sha256='b' * 64,
                        accounting='mistral_estimate_v1', attempts=20)
            with EvaluationJournal(directory, RATES, create=True, **args) as journal:
                record = journal.attempt(self.request, self.estimate,
                                         lambda r: CandidateResult({}, MISTRAL_MODEL, 'stop', 1500, 200, 1),
                                         case_sha256='c' * 64, repetition=1)
                self.assertEqual(record['outcome'], 'validated')
            lines = [json.loads(s) for s in (Path(directory) / 'reservations.jsonl').read_text().splitlines()]
            self.assertEqual(lines[0]['accounting_policy'], 'mistral_estimate_v1')
            self.assertEqual(lines[1]['estimated_input_tokens'], 1611)
            self.assertEqual(lines[2]['input_tokens'], 1500)
            self.assertEqual(lines[2]['input_estimate_delta'], -111)
            with EvaluationJournal(directory, RATES, **args) as journal:
                self.assertEqual(journal.ledger.reserved, Decimal('0.00204'))
                self.assertEqual(journal.ledger.attempts, 1)
            with self.assertRaises(CandidateError):
                with EvaluationJournal(directory, RATES, authorization_id='offline-only',
                                       fixture_manifest_sha256='b' * 64, attempts=20):
                    self.fail('accounting policy silently changed')
            lines[2]['usage_cost_usd'] = '0'
            (Path(directory) / 'reservations.jsonl').write_text(
                ''.join(json.dumps(row) + '\n' for row in lines))
            with self.assertRaises(CandidateError):
                with EvaluationJournal(directory, RATES, **args):
                    self.fail('corrupt reconciliation accepted')

    def test_full_offline_pipeline_uses_estimates_and_fake_calls_only(self):
        report = rehearse(self.tokenizer_path)
        self.assertEqual(report['attempts'], 20)
        self.assertEqual(len(report['records']), 24)
        self.assertEqual(Decimal(report['reserved_usd']), Decimal('0.04080'))
        validated = [r for r in report['records'] if r['outcome'] == 'validated']
        self.assertEqual(len(validated), 20)
        self.assertTrue(all(r['input_estimate_delta'] == 100 for r in validated))
        self.assertFalse(report['hosted_schema_accounting_verified'])
        self.assertNotIn('offline-placeholder', json.dumps(report))
        self.assertNotIn('summary', json.dumps(report))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tokenizer-file', required=True, type=Path)
    parser.add_argument('--report-json', type=Path)
    args = parser.parse_args()
    EstimatedEvaluationTests.tokenizer_path = args.tokenizer_file
    with patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden')):
        result = unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(EstimatedEvaluationTests))
        if not result.wasSuccessful():
            return 1
        if args.report_json:
            report = rehearse(args.tokenizer_file)
            args.report_json.write_text(json.dumps(report, indent=2) + '\n')
            print(f"Offline synthetic attempts: {report['attempts']}; retained reservations: ${report['reserved_usd']}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
