#!/usr/bin/env python3
"""Build a minimal reviewed candidate from the saved deployed ZIP, entirely local."""
import argparse
import ast
import base64
import hashlib
import json
import os
from pathlib import Path
import zipfile

ROOT=Path(__file__).resolve().parents[1]
BASELINE='xGEB34kGMlK9nn/weSHg5gvfuelsKMHsAHcdCeaHDMw='


def build(baseline,output):
    baseline=Path(baseline);output=Path(output)
    if base64.b64encode(hashlib.sha256(baseline.read_bytes()).digest()).decode()!=BASELINE:
        raise ValueError('deployed baseline hash changed; review before packaging')
    if output.resolve().is_relative_to(ROOT) or output.is_symlink() or output.parent.stat().st_mode & 0o077:
        raise ValueError('candidate requires a private external directory')
    with zipfile.ZipFile(baseline) as archive:
        files={name:archive.read(name) for name in archive.namelist() if not name.endswith('/')}
    original=dict(files)
    handler=files['news_ai_orchestration.py'].decode()
    working=(ROOT/'lambda/news_ai_orchestration.py').read_text();tree=ast.parse(working)
    additions=[]
    for node in tree.body:
        if isinstance(node,ast.FunctionDef) and node.name in {'_merge_ai_insight_mistral_eu','_secrets_client','refresh_weekly_energy_input'}:
            additions.append(ast.get_source_segment(working,node))
    if len(additions)!=3:raise ValueError('missing integration functions')
    marker='    model_id = str(event.get("bedrock_model_id") or _env("BEDROCK_MODEL_ID"))'
    if handler.count(marker)!=1:raise ValueError('unexpected deployed handler')
    base_tree=ast.parse(handler)
    for name in ['export_energy_input','create_ai_input_bundle','publish_dashboard_snapshot']:
        before=next(n for n in base_tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
        after=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
        handler=handler.replace(ast.get_source_segment(files['news_ai_orchestration.py'].decode(),before),ast.get_source_segment(working,after),1)
    handler=handler.replace('import os\n','import os\nimport datetime as dt\n',1)
    handler=handler.replace(marker,'''    backend = _env('AI_ORCHESTRATION_BACKEND', 'bedrock_invoke')
    if backend == 'mistral_eu':
        return _merge_ai_insight_mistral_eu(event, state, bundle, s3_client)
    if backend != 'bedrock_invoke':
        raise ValueError('unsupported configured AI backend')
'''+marker)
    handler=handler.replace('        \"InitializeRun\": initialize_run,','        \"InitializeRun\": initialize_run,\n        \"RefreshWeeklyEnergyInput\": refresh_weekly_energy_input,',1)
    handler+='\n\n'+'\n\n'.join(additions)+'\n'
    compile(handler,'news_ai_orchestration.py','exec')
    files['news_ai_orchestration.py']=handler.encode()
    for name in ['mistral_small_runtime.py','mistral_api.py','retirement_candidates.py','retirement_deadline.py','weekly_refresh.py']:
        files['energy_market/'+name]=(ROOT/'energy_market'/name).read_bytes()
    fd=os.open(output,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,'wb') as stream:
        with zipfile.ZipFile(stream,'w',zipfile.ZIP_DEFLATED) as archive:
            for name,body in sorted(files.items()):archive.writestr(name,body)
    delta=[name for name in sorted(files) if original.get(name)!=files[name]]
    report={'baseline_sha256_base64':BASELINE,'candidate_sha256_base64':base64.b64encode(hashlib.sha256(output.read_bytes()).digest()).decode(),
            'changed_or_added_files':delta,'unchanged_baseline_files':len(files)-len(delta),
            'secrets_included':False,'evaluation_helpers_included':False,'nova_branch_included':False}
    print(json.dumps(report,indent=2))
    return report

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--baseline',required=True);parser.add_argument('--output',required=True)
    args=parser.parse_args();build(args.baseline,args.output)
