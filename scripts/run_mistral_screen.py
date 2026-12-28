#!/usr/bin/env python3
"""Fixed synthetic migration screen, with manual review between small chunks."""
import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_tokenizer import load_mistral_tokenizer, estimate_mistral_request
from energy_market.retirement_candidates import CandidateError
from energy_market.retirement_screen import prepare, run_chunk


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['prepare', 'run-chunk'])
    parser.add_argument('--directory', required=True, type=Path)
    parser.add_argument('--tokenizer-file', required=True, type=Path)
    parser.add_argument('--first-directory', type=Path)
    parser.add_argument('--retest-directory', type=Path)
    parser.add_argument('--authorization-id')
    parser.add_argument('--authorize-paid-screen', action='store_true')
    parser.add_argument('--max-calls', type=int, default=3)
    args = parser.parse_args()
    try:
        tokenizer = load_mistral_tokenizer(args.tokenizer_file)
        estimate = lambda request: estimate_mistral_request(tokenizer, request)
        if args.mode == 'prepare':
            result = prepare(args.directory, args.first_directory, args.retest_directory, estimate)
        else:
            if not args.authorize_paid_screen or not os.environ.get('MISTRAL_API_KEY'):
                raise CandidateError('approval_or_credential_required')
            result = run_chunk(args.directory, authorization_id=args.authorization_id,
                               api_key=os.environ['MISTRAL_API_KEY'],
                               estimate_request=estimate, max_calls=args.max_calls)
        print(json.dumps(result, sort_keys=True))
        return 0 if not isinstance(result, list) or all(r['outcome']=='validated' for r in result) else 1
    except CandidateError as error:
        print(json.dumps({'status':'blocked', 'code':error.code}))
    except Exception:
        print(json.dumps({'status':'blocked','code':'screen_preflight_capture_or_review_failure'}))
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
