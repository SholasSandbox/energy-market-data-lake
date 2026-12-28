import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import unittest
from energy_market import mistral_small_retest as r

class Checks(unittest.TestCase):
    def test_explicit_bounds_and_unchanged_schema(self):
        bundle,request=r.prepare();params=request.parameters()
        old=r.screen.slots()[3][3].parameters()
        self.assertEqual(params['response_format'],old['response_format'])
        self.assertEqual(params['max_tokens'],4096)
        self.assertEqual(params['reasoning_effort'],'none')
        self.assertIn('Do not infer a settlement-period duration',params['messages'][0]['content'])
        self.assertNotEqual(request.sha256,r.screen.slots()[3][3].sha256)
    def test_retained_budget(self):
        self.assertEqual(str(r.PRIOR+r.screen.RESERVE),'0.40224048')

if __name__=='__main__':unittest.main()
