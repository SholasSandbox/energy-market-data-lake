"""Offline EU boundary and paid-screen gate checks."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import unittest
from unittest.mock import patch
import json
import tempfile
import time
from energy_market import mistral_large_evaluation as m
from energy_market.retirement_candidates import CandidateError

class Checks(unittest.TestCase):
    def test_inventory_budget(self):
        p=m.proposal()
        self.assertEqual(len(p['slots']),20)
        self.assertEqual(p['total_reserved_ceiling_usd'],'0.275040')
        self.assertEqual(len(p['blocked']),2)
    def test_request_model_schema(self):
        for e,rep,b,r in m.inventory()[1]:
            self.assertEqual(r.parameters()['model'],'mistral-large-4-0')
            self.assertTrue(r.parameters()['response_format']['json_schema']['strict'])
    def test_eu_host_and_no_redirect(self):
        with patch.object(m.http.client,'HTTPSConnection') as constructor:
            c=constructor.return_value;c.getresponse.return_value.status=302
            with self.assertRaises(CandidateError):m.transport(b'{}','fake')
            constructor.assert_called_once_with('api.eu.mistral.ai',timeout=5)
            c.getresponse.return_value.read.assert_not_called()
            c.close.assert_called_once()
    def test_oversize_rejected(self):
        with patch.object(m.http.client,'HTTPSConnection') as constructor:
            c=constructor.return_value;c.getresponse.return_value.status=200
            c.getresponse.return_value.read.return_value=b'x'*262145
            with self.assertRaises(CandidateError):m.transport(b'{}','fake')

class ResponseChecks(unittest.TestCase):
    def test_chunked_answer_reaches_validator_without_reasoning(self):
        response={'model':m.MODEL,'usage':{'prompt_tokens':100,'completion_tokens':400},
                  'choices':[{'finish_reason':'stop','message':{'content':[
                      {'type':'thinking','thinking':[{'type':'text','text':'PRIVATE_REASONING'}]},
                      {'type':'text','text':'{"answer":'}, {'type':'text','text':'1}'}]}}]}
        with patch.object(m,'_result',return_value='validated') as validate:
            self.assertEqual(m.parse_response(response,{},time.monotonic()),'validated')
            self.assertEqual(json.loads(validate.call_args.args[0]),{'answer':1})
            self.assertNotIn('PRIVATE_REASONING',repr(validate.call_args))
        receipt=m.response_metadata(response)
        self.assertEqual(receipt['usage']['completion_tokens'],400)
        self.assertNotIn('PRIVATE_REASONING',json.dumps(receipt))
    def test_no_final_text_and_unknown_chunks_rejected(self):
        for content in ([{'type':'thinking','thinking':[]}],
                        [{'type':'tool_call','name':'execute'}], None):
            with self.assertRaises(CandidateError):m.final_text(content)
    def test_length_finish_rejected_but_usage_receipt_survives(self):
        response={'model':m.MODEL,'usage':{'prompt_tokens':100,'completion_tokens':1600},
                  'choices':[{'finish_reason':'length','message':{'content':[]}}]}
        with self.assertRaisesRegex(CandidateError,'finish_reason'):
            m.parse_response(response,{},time.monotonic())
        self.assertEqual(m.response_metadata(response)['usage']['completion_tokens'],1600)
    def test_halted_state_cannot_dispatch(self):
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            folder.chmod(0o700)
            (folder/'proposal.json').write_text(json.dumps(m.proposal()))
            (folder/'state.json').write_text(json.dumps({'attempts':1,'halted':True}))
            with patch.object(m,'DIRECTORY',folder),patch.object(m,'transport') as network:
                with self.assertRaisesRegex(CandidateError,'halted_or_complete'):m.run_one('fake')
                network.assert_not_called()

class FollowupChecks(unittest.TestCase):
    def test_followup_binds_explicit_low_request(self):
        bundle, request = m.low_diagnostic_request()
        self.assertEqual(request.parameters()['reasoning_effort'], 'low')
        self.assertEqual(request.parameters()['max_tokens'],1600)
        self.assertEqual(request.sha256, 'e5713bea1fb4fb53777909ee734192e1e44a337d3fc612d1e716500e18a9710a')
    def test_followup_refuses_changed_predecessor(self):
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory);folder.chmod(0o700)
            (folder/'state.json').write_text(json.dumps({'attempts':2,'halted':True}))
            with patch.object(m,'DIRECTORY',folder),patch.object(m,'transport') as network:
                with self.assertRaisesRegex(CandidateError,'predecessor_state'):
                    m.run_low_diagnostic('fake')
                network.assert_not_called()

if __name__=='__main__':unittest.main()
