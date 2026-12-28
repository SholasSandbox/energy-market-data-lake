#!/usr/bin/env python3
"""Offline request/regression checks; never a claim of real model compliance."""
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import invoke_mistral, prepare_mistral_request
from energy_market.retirement_candidates import (
    CandidateError, EVIDENCE_SUFFICIENCY_POLICY, MISTRAL_MODEL,
    PreparedRequest, preflight,
)
from energy_market.managed_ai import build_ai_insight_prompt

FIXTURES = ROOT / 'tests/fixtures/model_retirement'


class GroundingPromptTests(unittest.TestCase):
    def setUp(self):
        blocker = patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden'))
        blocker.start()
        self.addCleanup(blocker.stop)
        self.manifest = json.loads((FIXTURES / 'manifest.json').read_text())
        self.instant = dt.datetime.fromisoformat(self.manifest['as_of'].replace('Z', '+00:00'))
        self.case = json.loads((FIXTURES / 'case-01.json').read_text())

    def test_all_frozen_cases_keep_their_intended_eligibility(self):
        eligible = blocked = 0
        for entry in self.manifest['cases']:
            raw = (FIXTURES / entry['file']).read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(), entry['sha256'])
            bundle = json.loads(raw)['bundle']
            if entry['expected_outcome'] != 'eligible':
                with self.assertRaises(CandidateError) as error:
                    prepare_mistral_request(bundle, as_of=self.instant)
                self.assertEqual(error.exception.code, entry['expected_outcome'])
                blocked += 1
                continue
            request = prepare_mistral_request(bundle, as_of=self.instant)
            parameters = request.parameters()
            self.assertEqual(parameters['model'], MISTRAL_MODEL)
            self.assertEqual(parameters['max_tokens'], 1600)
            prompt = parameters['messages'][0]['content']
            self.assertTrue(prompt.startswith(EVIDENCE_SUFFICIENCY_POLICY))
            self.assertTrue(prompt.endswith(json.dumps(bundle, indent=2, sort_keys=True)))
            self.assertEqual(parameters['response_format']['json_schema']['schema'],
                             json.loads((ROOT / 'schemas/ai_insight_v1.schema.json').read_text()))
            eligible += 1
        self.assertEqual((eligible, blocked), (10, 2))

    def test_previous_request_cannot_be_dispatched_under_new_preparation(self):
        current = prepare_mistral_request(self.case['bundle'], as_of=self.instant)
        parameters = current.parameters()
        parameters['messages'][0]['content'] = build_ai_insight_prompt(self.case['bundle'])
        old = PreparedRequest(MISTRAL_MODEL, json.dumps(parameters, sort_keys=True,
                              separators=(',', ':'), ensure_ascii=False).encode())
        self.assertEqual(old.sha256,
                         '35c21b7056c769b67c23b45c3295adfd83d95f073262b9b771e67db6859c03e0')
        self.assertNotEqual(old.sha256, current.sha256)
        transport = Mock()
        with self.assertRaises(CandidateError) as error:
            invoke_mistral(self.case['bundle'], api_key='offline-placeholder',
                           as_of=self.instant, prepared_request=old, transport=transport)
        self.assertEqual(error.exception.code, 'request_changed')
        transport.assert_not_called()

    def test_only_candidate_request_is_changed_and_bundle_is_not_mutated(self):
        bundle = copy.deepcopy(self.case['bundle'])
        original = copy.deepcopy(bundle)
        deployed_prompt = build_ai_insight_prompt(bundle)
        prepare_mistral_request(bundle, as_of=self.instant)
        self.assertEqual(bundle, original)
        self.assertEqual(build_ai_insight_prompt(bundle), deployed_prompt)
        self.assertNotIn(EVIDENCE_SUFFICIENCY_POLICY, deployed_prompt)

    def test_review_oracle_can_abstain_without_breaking_output_contract(self):
        # A hand-authored oracle proves the contract permits the desired answer,
        # not that any model will actually produce it. Real semantic review stays.
        from energy_market.retirement_candidates import validate_candidate_text
        output = copy.deepcopy(self.case['expected_output'])
        insight = output['insights'][0]
        insight.update(title='Synthetic GB energy evidence snapshot', risk_level='watch',
                       confidence=0.5, summary='Synthetic demand is 25,000 MW and '
                       'system buy price is GBP 85.25/MWh. Insufficient evidence '
                       'to assess trends, stability, or anomalies.',
                       validation_notes=['Watch indicates review is needed; market '
                                         'risk and confidence are not calibrated.'])
        validated = validate_candidate_text(json.dumps(output), self.case['bundle'])
        self.assertEqual(validated, output)


if __name__ == '__main__':
    unittest.main()
