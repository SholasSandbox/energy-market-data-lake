#!/usr/bin/env python3
"""Network-disabled Linux Lambda ZIP validation; mounts no real credentials."""
import argparse
from pathlib import Path
import subprocess

ROOT=Path(__file__).resolve().parents[1]
IMAGE='public.ecr.aws/lambda/python@sha256:0140f355eecd3de698dac44b989644e37ac1eb0638859eb1183f77763f6b2157'

def run(candidate):
    candidate=Path(candidate).resolve(strict=True)
    command=['docker','run','--rm','--platform','linux/amd64','--network','none',
        '--ipc','none','--read-only','--tmpfs','/tmp:rw,exec,size=128m',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--pids-limit','32',
        '--memory','512m','--cpus','1','-e','AWS_EC2_METADATA_DISABLED=true']
    mounts=[(candidate,'/candidate.zip'),
        (ROOT/'scripts/check_mistral_small_candidate_package.py','/validation/scripts/check_mistral_small_candidate_package.py'),
        (ROOT/'tests/fixtures/model_retirement','/validation/tests/fixtures/model_retirement'),
        (ROOT/'docs/evidence/mistral-small4-corrected-screen-20261222.json','/validation/docs/evidence/mistral-small4-corrected-screen-20261222.json')]
    for source,target in mounts:
        command += ['--mount',f'type=bind,src={source},dst={target},readonly']
    command += ['--entrypoint','/var/lang/bin/python3.11',IMAGE,
        '/validation/scripts/check_mistral_small_candidate_package.py','/candidate.zip','--full-linux']
    subprocess.run(command,check=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('candidate');args=parser.parse_args();run(args.candidate)
