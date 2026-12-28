#!/usr/bin/env python3
"""Audit official local 8B chat tokenization; never certify hosted API accounting.

No downloads, credentials, provider client or inference. The optional tokenizer
dependency belongs in an isolated validation environment, not Lambda requirements.
"""
import argparse
import copy
import datetime as dt
import hashlib
import importlib.metadata
import json
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import prepare_mistral_request
from energy_market.retirement_candidates import CandidateError, MISTRAL_MODEL, NOVA_MODEL
from energy_market.retirement_evaluation import Ledger, Rate, TokenEvidence, attempt_prepared

TOKENIZER_REPO = 'mistralai/Ministral-3-8B-Instruct-2512'
TOKENIZER_REVISION = '5b26027e7b19eeb4b7352e1fed3926375dd2cb4d'
TOKENIZER_SHA256 = '600bb27946565481ecf51ba8aee252e49b9a68507866080ac9c30185bb312843'
COMMON_VERSION = '1.13.0'
FIXTURES = ROOT / 'tests/fixtures/model_retirement'
ALLOWED_FIELDS = {'model', 'messages', 'max_tokens', 'temperature', 'response_format'}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def load_tokenizer(path):
    if digest(Path(path).read_bytes()) != TOKENIZER_SHA256:
        raise ValueError('tokenizer fingerprint differs from the reviewed model revision')
    if importlib.metadata.version('mistral-common') != COMMON_VERSION:
        raise ValueError('mistral-common version differs from the reviewed audit version')
    from mistral_common.tokens.tokenizers.mistral import MistralTokenizer
    tokenizer = MistralTokenizer.from_file(str(path))
    if type(tokenizer.instruct_tokenizer).__name__ != 'InstructTokenizerV13':
        raise ValueError('unexpected instruct tokenizer version')
    return tokenizer


def encode(tokenizer, parameters):
    # The upstream converter accepts extra kwargs. Do not silently drop a newly
    # introduced request field and then label the old chat count complete.
    if set(parameters) != ALLOWED_FIELDS or parameters['model'] != MISTRAL_MODEL:
        raise ValueError('unreviewed request fields/model')
    from mistral_common.protocol.instruct.request import ChatCompletionRequest
    parsed = ChatCompletionRequest.from_openai(**parameters)
    return tokenizer.encode_chat_completion(parsed).tokens, parsed


def local_evidence(request, count):
    # Intentionally ineligible for require_token_evidence/paid dispatch. A successful
    # local chat count does not prove hosted response_format/schema accounting.
    return TokenEvidence(request.model, request.sha256, count,
                         'local_chat_tokenizer_audit', False,
                         f'mistral-common/{COMMON_VERSION}/tekken-v13/{TOKENIZER_SHA256}',
                         'local-only')


def inspect_request(tokenizer, request):
    parameters = request.parameters()
    tokens, parsed = encode(tokenizer, parameters)
    raw_prompt = parameters['messages'][0]['content']
    raw_tokens = tokenizer.instruct_tokenizer.tokenizer.encode(raw_prompt, bos=False, eos=False)
    schema = parameters['response_format']['json_schema']['schema']
    changed = copy.deepcopy(parameters)
    changed['response_format']['json_schema']['schema'] = {
        'type': 'object', 'required': ['audit_marker'],
        'properties': {'audit_marker': {'type': 'string', 'description': 'different schema ' * 30}},
    }
    changed_tokens, _ = encode(tokenizer, changed)
    text_only = copy.deepcopy(parameters)
    text_only['response_format'] = {'type': 'text'}
    text_tokens, _ = encode(tokenizer, text_only)
    return {
        'request_sha256': request.sha256, 'request_bytes': len(request.body),
        'local_chat_input_tokens': len(tokens), 'raw_prompt_tokens': len(raw_tokens),
        'chat_framing_tokens': len(tokens) - len(raw_tokens),
        'token_sequence_sha256': digest(canonical(tokens).encode()),
        'within_12000_local_chat_tokens': 0 < len(tokens) <= 12000,
        'canonical_schema_present_in_prompt': canonical(schema) in raw_prompt,
        'schema_preserved_by_request_parser': parsed.response_format.json_schema.custom_schema == schema,
        'response_format_schema_mutation_changes_request_hash':
            digest(canonical(changed).encode()) != request.sha256,
        'response_format_schema_mutation_changes_token_sequence': changed_tokens != tokens,
        'text_response_format_has_same_token_sequence': text_tokens == tokens,
        'complete_hosted_request_accounting_verified': False,
        'paid_dispatch_evidence_eligible': False,
    }


def audit(tokenizer_path):
    tokenizer = load_tokenizer(tokenizer_path)
    manifest_raw = (FIXTURES / 'manifest.json').read_bytes()
    manifest = json.loads(manifest_raw)
    instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
    records = []
    for entry in manifest['cases']:
        if Path(entry['file']).name != entry['file']:
            raise ValueError('fixture path')
        raw = (FIXTURES / entry['file']).read_bytes()
        if digest(raw) != entry['sha256']:
            raise ValueError('fixture changed')
        case = json.loads(raw)
        record = {'case': entry['file'], 'case_sha256': entry['sha256']}
        try:
            request = prepare_mistral_request(case['bundle'], as_of=instant)
        except CandidateError as error:
            if error.code != entry['expected_outcome']:
                raise ValueError('unexpected fixture rejection') from None
            record['outcome'] = error.code
        else:
            if entry['expected_outcome'] != 'eligible':
                raise ValueError('unsafe case reached tokenizer')
            record.update(outcome='local_chat_count_only', **inspect_request(tokenizer, request))
        records.append(record)
    return {
        'mode': 'offline_official_tokenizer_audit', 'model': MISTRAL_MODEL,
        'tokenizer': {'repository': TOKENIZER_REPO, 'revision': TOKENIZER_REVISION,
                      'filename': 'tekken.json', 'sha256': TOKENIZER_SHA256,
                      'instruct_version': 'v13'},
        'dependencies': {name: importlib.metadata.version(name) for name in
                         ('mistral-common', 'tiktoken', 'pydantic')},
        'validation_python': sys.version.split()[0],
        'dependency_lock_sha256': digest((FIXTURES / 'tokenizer-audit-requirements.txt').read_bytes()),
        'fixture_manifest_sha256': digest(manifest_raw),
        'canonical_schema_file_sha256': digest((ROOT / 'schemas/ai_insight_v1.schema.json').read_bytes()),
        'complete_hosted_request_accounting_verified': False,
        'reason': 'Local v13 chat tokenization does not encode response_format schema changes; hosted schema/prompt expansion is unverified.',
        'no_network_credentials_or_inference': True,
        'sources': [
            f'https://huggingface.co/{TOKENIZER_REPO}/resolve/{TOKENIZER_REVISION}/tekken.json',
            'https://github.com/mistralai/mistral-common/tree/v1.13.0',
            'https://docs.mistral.ai/studio/conversations/structured-output/custom',
            'https://docs.mistral.ai/api/endpoint/responses',
        ],
        'records': records,
    }


class TokenizerAuditTests(unittest.TestCase):
    tokenizer_path = None

    @classmethod
    def setUpClass(cls):
        cls.tokenizer = load_tokenizer(cls.tokenizer_path)
        manifest = json.loads((FIXTURES / 'manifest.json').read_text())
        instant = dt.datetime.fromisoformat(manifest['as_of'].replace('Z', '+00:00'))
        bundle = json.loads((FIXTURES / 'case-01.json').read_text())['bundle']
        cls.request = prepare_mistral_request(bundle, as_of=instant)

    def test_exact_model_tokenizer_and_version_pinned(self):
        with patch('importlib.metadata.version', return_value='unreviewed'):
            with self.assertRaises(ValueError):
                load_tokenizer(self.tokenizer_path)
        with patch.object(Path, 'read_bytes', return_value=b'changed-tokenizer'):
            with self.assertRaises(ValueError):
                load_tokenizer(self.tokenizer_path)

    def test_complete_parser_preserves_schema_but_chat_encoder_does_not_cover_it(self):
        result = inspect_request(self.tokenizer, self.request)
        self.assertTrue(result['schema_preserved_by_request_parser'])
        self.assertTrue(result['canonical_schema_present_in_prompt'])
        self.assertFalse(result['response_format_schema_mutation_changes_token_sequence'])
        self.assertTrue(result['text_response_format_has_same_token_sequence'])
        self.assertFalse(result['complete_hosted_request_accounting_verified'])

    def test_official_chat_framing_included(self):
        tokens, _ = encode(self.tokenizer, self.request.parameters())
        result = inspect_request(self.tokenizer, self.request)
        self.assertEqual(tokens[0:2], [1, 3])  # BOS and user instruction opening.
        self.assertEqual(tokens[-1], 4)  # Assistant-generation boundary.
        self.assertEqual(result['chat_framing_tokens'], 3)

    def test_schema_embedded_in_prompt_changes_count(self):
        parameters = self.request.parameters()
        original, _ = encode(self.tokenizer, parameters)
        schema = canonical(parameters['response_format']['json_schema']['schema'])
        self.assertIn(schema, parameters['messages'][0]['content'])
        parameters['messages'][0]['content'] = parameters['messages'][0]['content'].replace(schema, '{}', 1)
        changed, _ = encode(self.tokenizer, parameters)
        self.assertLess(len(changed), len(original))

    def test_unicode_and_role_changes_are_tokenized(self):
        parameters = self.request.parameters()
        original, _ = encode(self.tokenizer, parameters)
        parameters['messages'][0]['content'] += '\n£ €/MWh — 零负荷 ⚡'
        changed, _ = encode(self.tokenizer, parameters)
        self.assertNotEqual(changed, original)
        parameters['messages'].insert(0, {'role': 'system', 'content': 'Explicit counting audit instruction.'})
        with_system, _ = encode(self.tokenizer, parameters)
        self.assertNotEqual(with_system, changed)

    def test_unknown_fields_not_silently_dropped(self):
        parameters = self.request.parameters()
        parameters['new_token_bearing_field'] = 'unreviewed'
        with self.assertRaises(ValueError):
            encode(self.tokenizer, parameters)
        parameters.pop('new_token_bearing_field')
        parameters['model'] = 'ministral-3b-2512'
        with self.assertRaises(ValueError):
            encode(self.tokenizer, parameters)

    def test_all_twelve_fixtures_and_safe_cases_locally_within_budget(self):
        report = audit(self.tokenizer_path)
        self.assertEqual(len(report['records']), 12)
        eligible = [r for r in report['records'] if r['outcome'] == 'local_chat_count_only']
        self.assertEqual(len(eligible), 10)
        self.assertTrue(all(r['within_12000_local_chat_tokens'] for r in eligible))
        self.assertEqual([r['outcome'] for r in report['records'][-2:]], ['stale_evidence', 'unsafe_evidence'])
        self.assertFalse(report['complete_hosted_request_accounting_verified'])

    def test_local_count_cannot_authorize_spend(self):
        from decimal import Decimal
        count = inspect_request(self.tokenizer, self.request)['local_chat_input_tokens']
        evidence = local_evidence(self.request, count)
        ledger = Ledger({m: Rate(Decimal('.15'), Decimal('.15')) for m in (MISTRAL_MODEL, NOVA_MODEL)})
        dispatch = Mock()
        with self.assertRaises(CandidateError):
            attempt_prepared(ledger, self.request, evidence, dispatch)
        self.assertEqual(ledger.attempts, 0)
        dispatch.assert_not_called()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tokenizer-file', required=True, type=Path)
    parser.add_argument('--report-json', type=Path)
    args = parser.parse_args()
    TokenizerAuditTests.tokenizer_path = args.tokenizer_file
    with patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden')):
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(TokenizerAuditTests)
        result = unittest.TextTestRunner().run(suite)
        if not result.wasSuccessful():
            return 1
        report = audit(args.tokenizer_file)
        if args.report_json:
            args.report_json.write_text(json.dumps(report, indent=2) + '\n')
        counts = [r['local_chat_input_tokens'] for r in report['records'] if 'local_chat_input_tokens' in r]
        print(f'Local chat counts: {min(counts)}–{max(counts)}; hosted complete-request accounting: UNVERIFIED')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
