#!/usr/bin/env python3
"""Offline durable-screen controls; fake model operations and no network."""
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

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from energy_market.mistral_api import prepare_mistral_request
from energy_market.retirement_candidates import CandidateResult, MISTRAL_MODEL
from energy_market.retirement_evaluation import TokenEstimate, MISTRAL_TOKENIZER_VERSION, MISTRAL_TOKENIZER_SHA256
from energy_market.retirement_first_call import prepare, run_first, write_private, first_fixture
from energy_market import retirement_screen as screen


def estimate(request):
    return TokenEstimate(MISTRAL_MODEL,request.sha256,2000,
                         MISTRAL_TOKENIZER_VERSION,MISTRAL_TOKENIZER_SHA256)


class ScreenTests(unittest.TestCase):
    def setUp(self):
        blocker=patch.object(socket.socket,'connect',side_effect=AssertionError('network forbidden'))
        blocker.start();self.addCleanup(blocker.stop)
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.first=self.root/'first';self.retest=self.root/'retest'
        self.directory=self.root/'screen';_,_,bundle,instant=first_fixture()
        self.result=CandidateResult({},MISTRAL_MODEL,'stop',2100,200,.01)
        today=dt.datetime.now(dt.UTC).date().isoformat()
        options=dict(authorization_id='fake-only',privacy_review_ref='fake-only',
                     accept_global_processing=True,authorize_paid_call=True,
                     operation=lambda:self.result,supervise=lambda op:op())
        with patch('energy_market.retirement_candidates.EVIDENCE_SUFFICIENCY_POLICY','Prior test prompt'):
            req=prepare_mistral_request(bundle,as_of=instant)
            prepare(self.first,screen.RATE,today,estimate(req))
            run_first(self.first,estimate=estimate(req),**options)
        write_private(self.first/'semantic-review.private.json',{
            'overall_gate':'failed_semantic_grounding','promotion_allowed':False,
            'journal_attempt':1,'request_sha256':req.sha256})
        req=prepare_mistral_request(bundle,as_of=instant)
        prepare(self.retest,screen.RATE,today,estimate(req),previous_directory=self.first)
        run_first(self.retest,estimate=estimate(req),**options)
        write_private(self.retest/'semantic-review.private.json',{
            'overall_gate':'passed','journal_attempt':1,'request_sha256':req.sha256})
        self.proposal=screen.prepare(self.directory,self.first,self.retest,estimate)

    def chunk(self,**changes):
        args=dict(authorization_id='fake-screen',api_key='offline-placeholder',
                  estimate_request=estimate,max_calls=3,supervise=lambda op:op(),
                  operation_factory=lambda *args:lambda:self.result)
        args.update(changes)
        return screen.run_chunk(self.directory,**args)

    def review(self,records):
        for r in records:
            write_private(self.directory/f"review-{r['attempt']:02d}.private.json",
                          {'attempt':r['attempt'],'overall_gate':'passed'})

    def test_inventory_and_all_reservations_counted(self):
        self.assertEqual(len(self.proposal['slots']),19)
        self.assertEqual(len(self.proposal['blocked_locally']),2)
        self.assertEqual(self.proposal['all_paid_attempts_including_failed_diagnostic'],21)
        self.assertEqual(Decimal(self.proposal['total_reserved_usd']),Decimal('.04284'))

    def test_manual_review_required_between_chunks(self):
        records=self.chunk(max_calls=1)
        factory=Mock()
        with self.assertRaises(FileNotFoundError):self.chunk(operation_factory=factory)
        factory.assert_not_called()
        self.review(records)
        self.assertEqual(len(self.chunk()),3)

    def test_full_screen_is_nineteen_new_calls_no_replays(self):
        records=[]
        while len(records)<19:
            group=self.chunk();records.extend(group);self.review(group)
        self.assertEqual(self.chunk(),[])
        slots={(r['case'],r['repetition']) for r in records}
        self.assertEqual(len(slots),19)
        journal=[json.loads(s) for s in (self.directory/'reservations.jsonl').read_text().splitlines()]
        self.assertEqual(sum(r['type']=='reserved' for r in journal),19)
        self.assertEqual((self.directory/'output-01.private.json').stat().st_mode & 0o777,0o600)

    def test_failure_stops_chunk_and_reopening(self):
        supervisor=Mock(side_effect=TimeoutError('sensitive-provider-error'))
        records=self.chunk(supervise=supervisor)
        self.assertEqual(len(records),1);self.assertEqual(supervisor.call_count,1)
        self.assertEqual(records[0]['outcome'],'failed_unknown_or_rejected')
        self.assertNotIn('sensitive',(self.directory/'reservations.jsonl').read_text())
        with self.assertRaises(Exception):self.chunk()

    def test_competing_directory_cannot_reuse_prior_runs(self):
        self.chunk(max_calls=1)
        competitor=self.root/'competitor'
        screen.prepare(competitor,self.first,self.retest,estimate)
        factory=Mock()
        with self.assertRaises(FileExistsError):
            screen.run_chunk(competitor,authorization_id='fake-other',api_key='fake',
                             estimate_request=estimate,operation_factory=factory)
        factory.assert_not_called()


if __name__=='__main__':unittest.main()
