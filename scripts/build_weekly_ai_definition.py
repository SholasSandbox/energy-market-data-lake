#!/usr/bin/env python3
"""Local reviewable overlay for the existing managed state machine definition."""
import argparse,json
from pathlib import Path

def build(original):
    d=json.loads(json.dumps(original))
    if d['StartAt']!='InitializeRun' or 'MergeAiInsightManaged' not in d['States']:
        raise ValueError('unexpected baseline state machine')
    d['Comment']='Weekly GB refresh followed by validated EU Mistral Small4 insight; private inputs and failure quarantine.'
    d['StartAt']='RefreshWeeklyEnergyInput'
    d['States']['RefreshWeeklyEnergyInput']={'Type':'Task','Resource':'arn:aws:states:::lambda:invoke',
        'TimeoutSeconds':540,'Parameters':{'FunctionName':d['States']['InitializeRun']['Parameters']['FunctionName'],'Payload':{'action':'RefreshWeeklyEnergyInput'}},'ResultPath':None,
        'Catch':d['States']['MergeAiInsightManaged']['Catch'],'Next':'InitializeRun'}
    d['States']['InitializeRun']['Parameters']['Payload']['dashboard_data_key']='dashboard/weekly-ai-input.json'
    d['States']['MergeAiInsightManaged'].pop('Retry',None)
    return d

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('baseline');parser.add_argument('output');args=parser.parse_args()
    original=json.loads(Path(args.baseline).read_text());original=json.loads(original['definition']) if 'definition' in original else original
    Path(args.output).write_text(json.dumps(build(original),indent=2)+'\n')
