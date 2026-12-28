#!/usr/bin/env python3
"""Offline regression screen. Network is forbidden; all output is synthetic."""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import https_transport, invoke_mistral
from energy_market.retirement_candidates import (
    CandidateError, MAX_RESPONSE_BYTES, MISTRAL_MODEL, NOVA_MODEL,
    invoke_nova, validate_candidate_text,
)

FIXTURES = ROOT / 'tests/fixtures/model_retirement'
MANIFEST = json.loads((FIXTURES / 'manifest.json').read_text())
AS_OF = dt.datetime.fromisoformat(MANIFEST['as_of'].replace('Z', '+00:00'))


class OfflineTests(unittest.TestCase):
    def setUp(self):
        self.network = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        self.network.start()
        self.addCleanup(self.network.stop)
        self.case = json.loads((FIXTURES / 'case-01.json').read_text())
        self.bundle = self.case['bundle']
        self.output = self.case['expected_output']

    def mistral_response(self, output=None):
        return {'model': MISTRAL_MODEL, 'choices': [{'finish_reason': 'stop',
                'message': {'content': json.dumps(self.output if output is None else output)}}],
                'usage': {'prompt_tokens': 2000, 'completion_tokens': 200}}

    def nova_response(self, output=None):
        return {'stopReason': 'end_turn', 'output': {'message': {'role': 'assistant',
                'content': [{'text': json.dumps(self.output if output is None else output)}]}},
                'usage': {'inputTokens': 2000, 'outputTokens': 200}}

    def run_nova(self, response, bundle=None):
        class Client:
            def converse(inner, **request):
                self.assertEqual(request['modelId'], NOVA_MODEL)
                self.assertEqual(request['inferenceConfig']['maxTokens'], 1600)
                self.assertNotIn('anthropic_version', request)
                return response
        return invoke_nova(Client(), self.bundle if bundle is None else bundle, as_of=AS_OF)

    def run_mistral(self, response, bundle=None):
        def transport(body, key):
            self.assertEqual(key, 'offline-placeholder')
            request = json.loads(body)
            self.assertEqual(request['model'], MISTRAL_MODEL)
            schema = json.loads((ROOT/'schemas/ai_insight_v1.schema.json').read_text())
            self.assertEqual(request['response_format']['json_schema']['schema'], schema)
            return 200, json.dumps(response).encode()
        return invoke_mistral(self.bundle if bundle is None else bundle,
                              api_key='offline-placeholder', as_of=AS_OF, transport=transport)

    def assert_code(self, code, operation):
        with self.assertRaises(CandidateError) as caught:
            operation()
        self.assertEqual(caught.exception.code, code)
        self.assertNotIn('sensitive-provider-text', str(caught.exception))

    def test_twelve_hashed_cases_both_adapters_twice(self):
        self.assertEqual(len(MANIFEST['cases']), 12)
        for entry in MANIFEST['cases']:
            with self.subTest(case=entry['file']):
                raw = (FIXTURES/entry['file']).read_bytes()
                self.assertEqual(hashlib.sha256(raw).hexdigest(), entry['sha256'])
                case = json.loads(raw)
                self.output = case['expected_output']
                for _ in range(2):
                    for call in (lambda: self.run_nova(self.nova_response(), case['bundle']),
                                 lambda: self.run_mistral(self.mistral_response(), case['bundle'])):
                        if entry['expected_outcome'] != 'eligible':
                            self.assert_code(entry['expected_outcome'], call)
                        else:
                            result = call()
                            self.assertEqual(result.payload, self.output)
                            insight = result.payload['insights'][0]
                            self.assertEqual(insight['energy_references'], case['expected_energy_references'])
                            self.assertEqual(insight['news_references'], case['expected_news_references'])
                            for number in case['numeric_checks']:
                                self.assertIn(str(number['value']), insight['summary'])
                            self.assertEqual(result.input_tokens, 2000)

    def test_invalid_outputs_both_routes(self):
        mutations = []
        bad = copy.deepcopy(self.output); del bad['insights'][0]['energy_references'][0]['metric']
        mutations.append(('schema', bad))
        bad = copy.deepcopy(self.output); bad['insights'][0]['energy_references'][0]['reference'] = 'invented'
        mutations.append(('energy_reference', bad))
        bad = copy.deepcopy(self.output); bad['insights'][0]['news_references'][0]['url'] = 'https://example.org/invented'
        mutations.append(('news_reference', bad))
        for code, bad in mutations:
            self.assert_code(code, lambda: self.run_nova(self.nova_response(bad)))
            self.assert_code(code, lambda: self.run_mistral(self.mistral_response(bad)))
        self.assert_code('malformed_output', lambda: validate_candidate_text('{', self.bundle))

    def test_finish_usage_and_response_shapes(self):
        for finish in ('max_tokens', 'content_filtered', 'guardrail_intervened', 'tool_use'):
            r = self.nova_response(); r['stopReason'] = finish
            self.assert_code('finish_reason', lambda: self.run_nova(r))
        for finish in ('length', 'tool_calls', 'error'):
            r = self.mistral_response(); r['choices'][0]['finish_reason'] = finish
            self.assert_code('finish_reason', lambda: self.run_mistral(r))
        self.assert_code('malformed_response', lambda: self.run_nova({}))
        self.assert_code('model', lambda: self.run_mistral({}))
        r = self.nova_response(); r['usage']['inputTokens'] = -1
        self.assert_code('usage', lambda: self.run_nova(r))
        r = self.mistral_response(); r['model'] = 'unapproved'
        self.assert_code('model', lambda: self.run_mistral(r))
        r = self.nova_response(); r['output']['message']['content'] = [{'toolUse': {}}]
        self.assert_code('content', lambda: self.run_nova(r))

    def test_http_failures_no_retries(self):
        for status, code in ((401,'authentication'),(403,'authentication'),(429,'rate_limit'),
                             (500,'server'),(302,'redirect'),(400,'request')):
            calls = []
            def transport(*args):
                calls.append(1)
                return status, b'sensitive-provider-text'
            self.assert_code(code, lambda: invoke_mistral(self.bundle, api_key='offline',
                             as_of=AS_OF, transport=transport))
            self.assertEqual(len(calls), 1)
        for error, code in ((TimeoutError('sensitive-provider-text'),'timeout'),
                            (RuntimeError('sensitive-provider-text'),'transport')):
            def transport(*args): raise error
            self.assert_code(code, lambda: invoke_mistral(self.bundle, api_key='offline',
                             as_of=AS_OF, transport=transport))
        self.assert_code('response_size', lambda: invoke_mistral(self.bundle, api_key='offline',
                         as_of=AS_OF, transport=lambda *a: (200,b'x'*(MAX_RESPONSE_BYTES+1))))

    def test_unsafe_blocked_before_transport_and_budget(self):
        for index, code in ((11,'stale_evidence'),(12,'unsafe_evidence')):
            bundle = json.loads((FIXTURES/f'case-{index:02}.json').read_text())['bundle']
            self.assert_code(code, lambda: invoke_mistral(bundle, api_key='offline', as_of=AS_OF,
                             transport=lambda *a: self.fail('unsafe request dispatched')))
        self.assert_code('output_budget', lambda: invoke_mistral(self.bundle, api_key='offline',
                         as_of=AS_OF, max_tokens=1601))
        bundle = copy.deepcopy(self.bundle); bundle['news_summary']['articles'][0]['summary'] = 'x'*13000
        self.assert_code('input_budget', lambda: invoke_mistral(bundle, api_key='offline', as_of=AS_OF))

    def test_nova_transport_errors_and_deadline(self):
        for provider_code, expected in (("AccessDeniedException", "authentication"),
                                         ("ThrottlingException", "rate_limit"),
                                         ("ServiceUnavailableException", "server"),
                                         ("ModelTimeoutException", "timeout")):
            calls = []
            class ProviderFailure(Exception):
                response = {"Error": {"Code": provider_code}}
            class Client:
                def converse(inner, **kwargs):
                    calls.append(1)
                    raise ProviderFailure("sensitive-provider-text")
            self.assert_code(expected, lambda: invoke_nova(Client(), self.bundle, as_of=AS_OF))
            self.assertEqual(calls, [1])
        with patch('energy_market.retirement_candidates.time.monotonic', side_effect=[0, 61]):
            self.assert_code('deadline', lambda: self.run_nova(self.nova_response()))
        r = self.mistral_response(); r['usage']['prompt_tokens'] = 12001
        self.assert_code('usage_budget', lambda: self.run_mistral(r))

    def test_real_transport_limits_and_redirect(self):
        from unittest.mock import MagicMock
        connection = MagicMock()
        connection.getresponse.return_value.status = 302
        with patch('http.client.HTTPSConnection', return_value=connection) as factory:
            self.assertEqual(https_transport(b'{}', 'offline'), (302,b''))
            factory.assert_called_once_with('api.mistral.ai', timeout=5)
            connection.sock.settimeout.assert_called_once_with(60)
            connection.getresponse.return_value.read.assert_not_called()
            connection.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
