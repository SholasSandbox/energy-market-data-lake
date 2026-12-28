"""Offline controls for revised paid screen; no credentials or network."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import json
import tempfile
import time
import unittest
from unittest.mock import patch
from energy_market import mistral_small_corrected_screen as s
from energy_market.retirement_candidates import CandidateError

class Checks(unittest.TestCase):
    def response(self,n=2500):
        return {'model':s.MODEL,'usage':{'prompt_tokens':2037,'completion_tokens':n},
                'choices':[{'finish_reason':'stop','message':{'content':[
                    {'type':'thinking','thinking':[]},{'type':'text','text':'{}'}]}}]}
    def test_revised_usage_accepted_without_old_1600_limit(self):
        with patch.object(s,'validate_candidate_text',return_value={'validated':True}), patch.object(s,'validate_time_bounds'):
            result=s.parse_response(self.response(),{},time.monotonic())
            self.assertEqual(result.output_tokens,2500)
    def test_over_limit_and_truncation_rejected(self):
        with self.assertRaisesRegex(CandidateError,'usage_budget'):
            s.parse_response(self.response(4097),{},time.monotonic())
        response=self.response();response['choices'][0]['finish_reason']='length'
        with self.assertRaisesRegex(CandidateError,'finish_reason'):
            s.parse_response(response,{},time.monotonic())
    def test_complete_budget_and_request(self):
        self.assertEqual(s.proposal()['total_retained_ceiling_usd'],'0.49590768')
        self.assertEqual(len(s.slots()),20)
        for e,rep,b,request in s.slots():
            self.assertEqual(request.parameters()['max_tokens'],4096)
            self.assertEqual(request.parameters()['reasoning_effort'],'none')
            self.assertTrue(request.parameters()['response_format']['json_schema']['strict'])
            prompt=request.parameters()['messages'][0]['content']
            self.assertIn('Summary completeness:',prompt)
            self.assertIn('Do not infer a settlement-period duration',prompt)
            self.assertLessEqual(len(request.body),12000)
    def test_failed_review_blocks_next_network_dispatch(self):
        with tempfile.TemporaryDirectory() as folder:
            d=Path(folder);d.chmod(0o700)
            packet=s.proposal();packet['predecessor_hashes']={}
            (d/'proposal.json').write_text(json.dumps(packet))
            (d/'reservation-01.json').write_text(json.dumps({'attempt':1,'reserved_usd':str(s.RESERVE),**packet['slots'][0]}))
            (d/'output-01.json').write_text('{}')
            (d/'review-01.json').write_text(json.dumps({'gate':'failed'}))
            # Exercise review rejection inside the historical proposal window.
            class ProposalDay(s.dt.date):
                @classmethod
                def today(cls):
                    return cls(2026, 12, 22)
            with patch.object(s.dt, 'date', ProposalDay), patch.object(s,'DIRECTORY',d), patch.object(s,'operation') as network:
                with self.assertRaisesRegex(CandidateError,'manual_review_required_or_failed'):s.run_one('fake')
                network.assert_not_called()

class TimeBoundsChecks(unittest.TestCase):
    def fixture(self):
        return json.loads((s.base.FIXTURES/'case-02.json').read_text())
    def test_source_timestamp_window_passes(self):
        fixture=self.fixture()
        s.validate_time_bounds(fixture['expected_output'],fixture['bundle'])
    def test_invented_half_hour_fails(self):
        fixture=self.fixture()
        fixture['expected_output']['insights'][0]['time_window']['end']='2026-11-01T07:30:00Z'
        with self.assertRaisesRegex(CandidateError,'unsupported_time_window'):
            s.validate_time_bounds(fixture['expected_output'],fixture['bundle'])

if __name__=='__main__':unittest.main()
