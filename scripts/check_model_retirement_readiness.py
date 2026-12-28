#!/usr/bin/env python3
"""Offline request/count binding tests. No clients, credentials or live mode."""
import copy
from dataclasses import replace
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import socket
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import invoke_mistral, prepare_mistral_request
from energy_market.retirement_candidates import (
    CandidateError, CandidateResult, MISTRAL_MODEL, NOVA_MODEL,
    invoke_nova, prepare_nova_request, serialize_request,
)
from energy_market.retirement_evaluation import (
    Ledger, Rate, TokenEvidence, attempt_prepared, count_nova_request,
)


class RequestBindingTests(unittest.TestCase):
    def setUp(self):
        blocker = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        blocker.start()
        self.addCleanup(blocker.stop)
        directory = ROOT / 'tests/fixtures/model_retirement'
        self.bundle = json.loads((directory / 'case-01.json').read_text())['bundle']
        self.output = json.loads((directory / 'case-01.json').read_text())['expected_output']
        manifest = json.loads((directory / 'manifest.json').read_text())
        self.as_of = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
        self.rates = {m: Rate(Decimal('0.165'), Decimal('0.165')) for m in (NOVA_MODEL, MISTRAL_MODEL)}

    def prepare(self, builder):
        return builder(self.bundle, as_of=self.as_of)

    def evidence(self, request, **changes):
        evidence = TokenEvidence(request.model, request.sha256, 2000,
                                 'validated_full_request_tokenizer', True,
                                 'synthetic-counter-for-tests-only', 'offline')
        return replace(evidence, **changes)

    def test_requests_are_frozen_complete_and_credentials_absent(self):
        for builder in (prepare_nova_request, prepare_mistral_request):
            request = self.prepare(builder)
            self.assertEqual(request, self.prepare(builder))
            parameters = request.parameters()
            parameters['messages'][0]['role'] = 'assistant'
            self.assertEqual(request.parameters()['messages'][0]['role'], 'user')
            self.assertNotIn(b'Authorization', request.body)
            self.assertNotIn(b'api_key', request.body)
        direct = self.prepare(prepare_mistral_request).parameters()
        canonical = json.loads((ROOT / 'schemas/ai_insight_v1.schema.json').read_text())
        self.assertEqual(direct['response_format']['json_schema']['schema'], canonical)

    def test_changed_request_never_reaches_adapter_transport(self):
        for builder in (prepare_nova_request, prepare_mistral_request):
            request = self.prepare(builder)
            variants = []
            for field in ('role', 'content'):
                parameters = request.parameters()
                parameters['messages'][0][field] = 'changed'
                variants.append(serialize_request(request.model, parameters))
            parameters = request.parameters()
            if request.model == MISTRAL_MODEL:
                parameters['response_format']['json_schema']['schema']['required'] = []
            else:
                parameters['inferenceConfig']['maxTokens'] = 1599
            variants.append(serialize_request(request.model, parameters))
            variants.append(replace(request, model='different-model'))
            for changed in variants:
                transport = Mock(side_effect=AssertionError('must not dispatch'))
                client = SimpleNamespace(converse=transport)
                with self.assertRaises(CandidateError) as caught:
                    if request.model == MISTRAL_MODEL:
                        invoke_mistral(self.bundle, api_key='offline', as_of=self.as_of,
                                       prepared_request=changed, transport=transport)
                    else:
                        invoke_nova(client, self.bundle, as_of=self.as_of, prepared_request=changed)
                self.assertEqual(caught.exception.code, 'request_changed')
                transport.assert_not_called()

    def test_input_changes_after_counting_block_dispatch(self):
        request = self.prepare(prepare_nova_request)
        changed = copy.deepcopy(self.bundle)
        changed['news_summary']['articles'][0]['summary'] += ' changed evidence'
        client = Mock()
        with self.assertRaises(CandidateError):
            invoke_nova(client, changed, as_of=self.as_of, prepared_request=request)
        client.converse.assert_not_called()

    def test_nova_counter_gets_all_messages_and_no_inference(self):
        request = self.prepare(prepare_nova_request)
        counter = Mock(return_value={'inputTokens': 2000})
        client = SimpleNamespace(meta=SimpleNamespace(region_name='eu-west-2'), count_tokens=counter)
        evidence = count_nova_request(client, request)
        counter.assert_called_once_with(modelId=NOVA_MODEL,
                                       input={'converse': {'messages': request.parameters()['messages']}})
        self.assertEqual(evidence.request_sha256, request.sha256)
        self.assertEqual(evidence.location, 'eu-west-2')
        self.assertTrue(evidence.verified)  # The fake counter is synthetic.

    def test_counter_failures_are_sanitized_and_never_estimated(self):
        request = self.prepare(prepare_nova_request)
        for result in ({}, {'inputTokens': True}, {'inputTokens': 12001}, {'inputTokens': 0}):
            client = SimpleNamespace(meta=SimpleNamespace(region_name='eu-west-2'),
                                     count_tokens=Mock(return_value=result))
            with self.assertRaises(CandidateError):
                count_nova_request(client, request)
        client.count_tokens.side_effect = RuntimeError('sensitive-provider-body')
        with self.assertRaises(CandidateError) as caught:
            count_nova_request(client, request)
        self.assertEqual(str(caught.exception), 'candidate failure: token_accounting_unverified')
        client.meta.region_name = 'us-east-1'
        client.count_tokens.reset_mock()
        with self.assertRaises(CandidateError):
            count_nova_request(client, request)
        client.count_tokens.assert_not_called()
        client.meta.region_name = 'eu-west-2'
        parameters = request.parameters()
        parameters['system'] = [{'text': 'new token-bearing field'}]
        with self.assertRaises(CandidateError):
            count_nova_request(client, serialize_request(NOVA_MODEL, parameters))
        client.count_tokens.assert_not_called()

    def test_proof_checked_before_spend_or_dispatch(self):
        for builder in (prepare_nova_request, prepare_mistral_request):
            request = self.prepare(builder)
            bad = [None, self.evidence(request, verified=False),
                   self.evidence(request, counter_version=''), self.evidence(request, location=''),
                   self.evidence(request, request_sha256='0' * 64),
                   self.evidence(request, method='bytes_divided_by_four')]
            for evidence in bad:
                ledger, dispatch = Ledger(self.rates), Mock()
                with self.assertRaises(CandidateError):
                    attempt_prepared(ledger, request, evidence, dispatch)
                self.assertEqual(ledger.attempts, 0)
                self.assertEqual(ledger.reserved, 0)
                dispatch.assert_not_called()

    def test_exact_counted_bytes_dispatched_and_mismatch_halts(self):
        for builder in (prepare_nova_request, prepare_mistral_request):
            request = self.prepare(builder)
            ledger = Ledger(self.rates)
            result = CandidateResult({}, request.model, 'stop', 2000, 200, 1)
            dispatch = Mock(return_value=result)
            record = attempt_prepared(ledger, request, self.evidence(request), dispatch)
            dispatch.assert_called_once_with(request)
            self.assertEqual(record['outcome'], 'validated')
            result = replace(result, input_tokens=2001)
            record = attempt_prepared(ledger, request, self.evidence(request), lambda r: result)
            self.assertEqual(record['outcome'], 'failed_unknown_or_rejected')
            self.assertTrue(ledger.halted)
            self.assertEqual(ledger.attempts, 2)
            self.assertGreater(ledger.reserved, 0)

    def test_counted_request_reaches_each_real_adapter_unchanged(self):
        for builder in (prepare_nova_request, prepare_mistral_request):
            request = self.prepare(builder)
            def dispatch(prepared):
                if prepared.model == MISTRAL_MODEL:
                    def transport(body, key):
                        self.assertEqual(body, request.body)
                        return 200, json.dumps({
                            'model': MISTRAL_MODEL, 'choices': [{'finish_reason': 'stop',
                            'message': {'content': json.dumps(self.output)}}],
                            'usage': {'prompt_tokens': 2000, 'completion_tokens': 200}}).encode()
                    return invoke_mistral(self.bundle, api_key='offline', as_of=self.as_of,
                                          prepared_request=prepared, transport=transport)
                def converse(**parameters):
                    self.assertEqual(parameters, request.parameters())
                    return {'stopReason': 'end_turn', 'output': {'message': {
                        'role': 'assistant', 'content': [{'text': json.dumps(self.output)}]}},
                        'usage': {'inputTokens': 2000, 'outputTokens': 200}}
                return invoke_nova(SimpleNamespace(converse=converse), self.bundle,
                                   as_of=self.as_of, prepared_request=prepared)
            result = attempt_prepared(Ledger(self.rates), request, self.evidence(request), dispatch)
            self.assertEqual(result['outcome'], 'validated')


if __name__ == '__main__':
    unittest.main()
