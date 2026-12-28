#!/usr/bin/env python3
"""Offline-only evaluation rehearsal and spend-control tests; never live inference."""
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.retirement_candidates import CandidateError, CandidateResult, MISTRAL_MODEL, NOVA_MODEL, preflight
from energy_market.retirement_evaluation import Ledger, Rate, TokenEvidence, require_token_evidence
from energy_market.mistral_api import invoke_mistral
from energy_market.retirement_candidates import invoke_nova

FIXTURES = ROOT / 'tests/fixtures/model_retirement'
# Deliberately test-only prices, not a verified regional quote.
RATES = {model: Rate(Decimal('0.165'), Decimal('0.165')) for model in (MISTRAL_MODEL, NOVA_MODEL)}


def rehearse():
    manifest = json.loads((FIXTURES / 'manifest.json').read_text())
    if len(manifest['cases']) != 12 or len({e['file'] for e in manifest['cases']}) != 12:
        raise ValueError('fixture inventory')
    instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
    ledger, records = Ledger(RATES), []
    for entry in manifest['cases']:
        if Path(entry['file']).name != entry['file']:
            raise ValueError('fixture path')
        raw = (FIXTURES / entry['file']).read_bytes()
        if hashlib.sha256(raw).hexdigest() != entry['sha256']:
            raise ValueError('fixture hash')
        case = json.loads(raw)
        for model in RATES:
            for repetition in (1, 2):
                identity = {'case_sha256': entry['sha256'], 'repetition': repetition}
                try:
                    preflight(case['bundle'], as_of=instant)
                except CandidateError as exc:
                    if exc.code != entry['expected_outcome']:
                        raise ValueError('unexpected preflight outcome') from None
                    records.append(dict(identity, model=model, outcome=exc.code))
                    continue
                if entry['expected_outcome'] != 'eligible':
                    raise ValueError('unsafe case was eligible')
                text = json.dumps(case['expected_output'])
                def transport(body, key):
                    # The rehearsal consumes the complete serialized request,
                    # including schema/wrappers, but uses synthetic token usage.
                    json.loads(body)
                    response = {'model': model, 'choices': [{'finish_reason': 'stop',
                                'message': {'content': text}}],
                                'usage': {'prompt_tokens': 2000, 'completion_tokens': 200}}
                    return 200, json.dumps(response).encode()
                class Client:
                    def converse(self, **request):
                        json.dumps(request)
                        return {'stopReason': 'end_turn', 'output': {'message': {
                            'role': 'assistant', 'content': [{'text': text}]}},
                            'usage': {'inputTokens': 2000, 'outputTokens': 200}}
                def dispatch():
                    if model == NOVA_MODEL:
                        return invoke_nova(Client(), case['bundle'], as_of=instant)
                    return invoke_mistral(case['bundle'], api_key='offline-placeholder',
                                          as_of=instant, transport=transport)
                record = ledger.attempt(model, 2000, dispatch)
                records.append(dict(identity, **record))
                if ledger.halted:
                    raise ValueError('rehearsal stopped')
    return {'mode': 'offline_synthetic', 'provider_token_accounting': 'unverified',
            'pricing': 'test_only', 'promotion': 'pending_manual_and_live_gates',
            'attempts': ledger.attempts, 'reserved_usd': str(ledger.reserved), 'records': records}


class ControlsTests(unittest.TestCase):
    def setUp(self):
        blocker = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        blocker.start()
        self.addCleanup(blocker.stop)

    def test_rehearsal(self):
        report = rehearse()
        self.assertEqual(report['attempts'], 40)
        self.assertEqual(len(report['records']), 48)
        self.assertEqual(Decimal(report['reserved_usd']), Decimal('0.089760'))
        self.assertNotIn('summary', json.dumps(report))
        self.assertNotIn('offline-placeholder', json.dumps(report))

    def test_attempt_and_cost_ceiling_before_dispatch(self):
        for ledger in (Ledger(RATES, attempts=1), Ledger(RATES, dollars=Decimal('0.003'))):
            ledger.reserve(NOVA_MODEL, 2000)
            with self.assertRaises(CandidateError):
                ledger.attempt(NOVA_MODEL, 2000, lambda: self.fail('must not dispatch'))
            self.assertEqual(ledger.attempts, 1)

    def test_unknown_outcome_keeps_reservation_and_halts(self):
        ledger = Ledger(RATES)
        def fail():
            raise TimeoutError('secret-provider-body')
        record = ledger.attempt(MISTRAL_MODEL, 2000, fail)
        self.assertEqual(ledger.attempts, 1)
        self.assertGreater(ledger.reserved, 0)
        self.assertNotIn('secret', json.dumps(record))
        with self.assertRaises(CandidateError):
            ledger.reserve(NOVA_MODEL, 2000)

    def test_token_types_and_limits(self):
        for count in (True, -1, 0, 12001, 2.5, '2000'):
            ledger = Ledger(RATES)
            with self.assertRaises(CandidateError):
                ledger.reserve(NOVA_MODEL, count)
            self.assertEqual(ledger.attempts, 0)
        ledger = Ledger(RATES)
        for _ in range(48):
            ledger.reserve(NOVA_MODEL, 12000)
        with self.assertRaises(CandidateError):
            ledger.reserve(NOVA_MODEL, 1)
        self.assertEqual(ledger.reserved, Decimal('0.107712'))

    def test_invalid_usage_halts(self):
        ledger = Ledger(RATES)
        result = CandidateResult({}, NOVA_MODEL, 'end_turn', 12001, 200, 1)
        self.assertEqual(ledger.attempt(NOVA_MODEL, 2000, lambda: result)['outcome'],
                         'failed_unknown_or_rejected')
        self.assertTrue(ledger.halted)

    def test_token_evidence_binding(self):
        from dataclasses import replace
        request = b'{"complete": "synthetic request including schema"}'
        evidence = TokenEvidence(NOVA_MODEL, hashlib.sha256(request).hexdigest(),
                                 2000, 'validated_full_request_tokenizer', True)
        self.assertEqual(require_token_evidence(NOVA_MODEL, request, evidence), 2000)
        for bad in (replace(evidence, verified=False), replace(evidence, model=MISTRAL_MODEL),
                    replace(evidence, method='characters_divided_by_four'),
                    replace(evidence, input_tokens=True), replace(evidence, input_tokens=12001)):
            with self.assertRaises(CandidateError):
                require_token_evidence(NOVA_MODEL, request, bad)
        with self.assertRaises(CandidateError):
            require_token_evidence(NOVA_MODEL, request + b'changed', evidence)

    def test_invalid_rates(self):
        for value in ('NaN', 'Infinity', '-1', '0'):
            with self.assertRaises(ValueError):
                Rate(Decimal(value), Decimal('1'))


if __name__ == '__main__':
    # No live flag, endpoint option, credential lookup or cloud client factory.
    unittest.main()
